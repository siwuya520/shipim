// Package memory 提供 internal/domain/ports.go 中全部 Store 接口的纯内存实现，
// 用于单元测试与本地开发；生产实现见 mysqlstore / redisstore / mongostore 等子包。
// 所有实现均以 sync.RWMutex 或 sync.Mutex 保护共享 map，
// 并刻意省略 TTL 清理、分页游标持久化等生产特性（见各 store 注释）。
package memory

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// BucketSize 定义 OpenIM 风格的 100 条消息分桶粒度。
const BucketSize = 100

// ============================================================
// 0. 唯一账号映射存储（模拟数据库唯一约束 (app_id, partner, pid) -> user_id）
// ============================================================

// AccountStore 实现 domain.AccountStore：用 map 模拟数据库唯一约束 (app_id, partner, pid) -> user_id。
// nextUID 模拟自增主键，由 mu 串行保护，保证并发注册不分配重复 UID。
type AccountStore struct {
	mu      sync.Mutex        // 串行保护 nextUID 与 byKey，避免并发注册分配重复 UID
	nextUID uint64            // 下一个待分配的 UID，初值 10000 对齐 MySQL 自增起点
	byKey   map[string]uint64 // 三元组 key -> user_id 的唯一映射
}

// NewAccountStore 构造空账号映射；nextUID 从 10000 起，对齐 MySQL 表 AUTO_INCREMENT 起点。
func NewAccountStore() *AccountStore {
	return &AccountStore{
		nextUID: 10000,
		byKey:   make(map[string]uint64),
	}
}

// ResolveOrCreateUser 实现 domain.AccountStore：按三元组查重，命中直接复用，否则原子分配新 UID。
// 由登录/注册链路调用；用整段互斥锁模拟数据库唯一索引，避免并发注册拿到相同 user_id。
func (s *AccountStore) ResolveOrCreateUser(_ context.Context, appID, partner, pid string) (uint64, error) {
	normApp := domain.NormalizeAppID(appID)
	partner = strings.TrimSpace(partner)
	pid = strings.TrimSpace(pid)
	if partner == "" || pid == "" {
		return 0, errors.New("partner and pid required")
	}
	k := normApp + "|" + partner + "|" + pid
	s.mu.Lock()
	defer s.mu.Unlock()
	if uid, ok := s.byKey[k]; ok {
		return uid, nil
	}
	s.nextUID++
	uid := s.nextUID
	s.byKey[k] = uid
	return uid, nil
}

// ============================================================
// 1. 严格 Token 鉴权器（支持权威租户声明提取）
// ============================================================

// TokenAuth 实现 domain.TokenAuth：严格校验 token 与租户声明，不依赖外部鉴权服务。
// CustomFn 非空时完全接管校验逻辑，用于注入自定义鉴权或通过测试的桩。
type TokenAuth struct {
	CustomFn func(appID string, userID uint64, token string) error // 非空时接管全部鉴权逻辑，用于自定义校验或测试桩
}

// Validate 实现 domain.TokenAuth.Validate：只做合法性校验，不返回租户声明。
// 由 Gateway 建连鉴权路径调用；实际解析逻辑复用 AuthenticateClaims。
func (a *TokenAuth) Validate(ctx context.Context, appID string, userID uint64, token string) error {
	_, err := a.AuthenticateClaims(ctx, appID, userID, token)
	return err
}

// AuthenticateClaims 解析 token 并提取权威租户：优先 CustomFn，其次 tok:app:uid，最后兼容 tok:uid。
// claimedAppID 与新格式内嵌的 app 不一致时拒绝，防止跨租户伪造；由需要租户身份的入口调用。
func (a *TokenAuth) AuthenticateClaims(_ context.Context, claimedAppID string, userID uint64, token string) (domain.TokenClaims, error) {
	if token == "" || userID == 0 {
		return domain.TokenClaims{}, errors.New("empty token or user_id")
	}
	if a.CustomFn != nil {
		if err := a.CustomFn(claimedAppID, userID, token); err != nil {
			return domain.TokenClaims{}, err
		}
		return domain.TokenClaims{AppID: domain.NormalizeAppID(claimedAppID), UserID: userID}, nil
	}
	// 新格式：tok:<app_id>:<uid>（严格锁定签名/签发时的权威租户）
	parts := strings.Split(token, ":")
	if len(parts) == 3 && parts[0] == "tok" {
		tokApp := domain.NormalizeAppID(parts[1])
		uid, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil || uid != userID {
			return domain.TokenClaims{}, errors.New("invalid token user_id")
		}
		if strings.TrimSpace(claimedAppID) != "" && domain.NormalizeAppID(claimedAppID) != tokApp {
			return domain.TokenClaims{}, errors.New("token app_id mismatch")
		}
		return domain.TokenClaims{AppID: tokApp, UserID: userID}, nil
	}
	// 兼容测试简写：tok:<uid>
	expected := fmt.Sprintf("tok:%d", userID)
	if token != expected {
		return domain.TokenClaims{}, errors.New("invalid token")
	}
	return domain.TokenClaims{AppID: domain.NormalizeAppID(claimedAppID), UserID: userID}, nil
}

// ============================================================
// 2. 租户隔离多端在线路由表 + 独立不归零代数 + 待踢旧连接记录
// ============================================================

// RouteStore 实现 domain.RouteStore：按租户+用户+设备维护在线路由、独立代数、待踢记录与封禁标记。
// routes / epochs / pendingKicks / banned 四张 map 由 mu 保护；
// subs / nextSub 由独立的 subMu 保护，避免订阅回调与路由写入互相阻塞。
type RouteStore struct {
	mu           sync.RWMutex                                     // 保护 routes/epochs/pendingKicks/banned 与 gen
	routes       map[domain.UserKey]map[string]domain.DeviceRoute // 用户 -> 设备 -> 在线路由
	epochs       map[domain.UserKey]map[string]uint64             // 用户 -> 设备 -> 独立不归零代数
	pendingKicks map[domain.UserKey]map[string]domain.DeviceRoute // 用户 -> 设备 -> 待确认踢断的旧连接
	banned       map[domain.UserKey]bool                          // 封禁标记，命中后该用户所有路由均不可见
	gen          atomic.Uint64                                    // 全局路由代数，原子递增供外部判断路由视图是否变化

	subMu   sync.RWMutex                            // 独立保护 subs/nextSub，避免回调期间阻塞路由写入
	nextSub uint64                                  // 订阅 ID 自增源
	subs    map[uint64]func(string, uint64, string) // 订阅 ID -> 路由变更回调
}

// NewRouteStore 构造全空路由表；由内存 Bundle 在装配阶段调用。
func NewRouteStore() *RouteStore {
	return &RouteStore{
		routes:       make(map[domain.UserKey]map[string]domain.DeviceRoute),
		epochs:       make(map[domain.UserKey]map[string]uint64),
		pendingKicks: make(map[domain.UserKey]map[string]domain.DeviceRoute),
		banned:       make(map[domain.UserKey]bool),
		subs:         make(map[uint64]func(string, uint64, string)),
	}
}

// BindDevice 是 BindOrReuseSession 的薄封装，只对外返回新代数。
// 由 State 的首次设备绑定调用。
func (s *RouteStore) BindDevice(ctx context.Context, r domain.DeviceRoute) (uint64, error) {
	res, err := s.BindOrReuseSession(ctx, r, 0)
	if err != nil {
		return 0, err
	}
	return res.Generation, nil
}

// SwapDevice 在绑定新设备的同时返回待踢的旧连接，供调用方主动踢断旧端。
// 由多端抢占/换机登录调用。
func (s *RouteStore) SwapDevice(ctx context.Context, r domain.DeviceRoute) (uint64, *domain.DeviceRoute, error) {
	res, err := s.BindOrReuseSession(ctx, r, 0)
	if err != nil {
		return 0, nil, err
	}
	return res.Generation, res.PendingKick, nil
}

// BindOrReuseSession 是路由绑定核心：(GatewayID, ConnID) 相同且租约有效时幂等复用、不递增代数；
// 否则递增设备代数并把旧连接记入 pendingKicks，供后续踢人回执确认。
// 由 State 会话绑定调用；全程持 s.mu 写锁，最后释放锁再广播变更。
func (s *RouteStore) BindOrReuseSession(_ context.Context, r domain.DeviceRoute, prevConnID uint64) (domain.BindSessionResult, error) {
	nowMs := time.Now().UnixMilli()
	r.AppID = domain.NormalizeAppID(r.AppID)
	uk := domain.NewUserKey(r.AppID, r.UserID)

	s.mu.Lock()
	if s.banned[uk] {
		s.mu.Unlock()
		return domain.BindSessionResult{}, domain.ErrUserBanned
	}
	devs, ok := s.routes[uk]
	if !ok {
		devs = make(map[string]domain.DeviceRoute)
		s.routes[uk] = devs
	}
	pkMap, ok := s.pendingKicks[uk]
	if !ok {
		pkMap = make(map[string]domain.DeviceRoute)
		s.pendingKicks[uk] = pkMap
	}

	// 场景 1：相同 (GatewayID, ConnID) 且租约仍有效 -> 幂等重绑，不递增代数，原样返回尚未确认踢断的旧连接
	if cur, exists := devs[r.DeviceID]; exists &&
		cur.ConnID == r.ConnID && r.ConnID > 0 &&
		cur.GatewayID == r.GatewayID &&
		(cur.LeaseUntilMs == 0 || nowMs <= cur.LeaseUntilMs) {
		cur.LeaseUntilMs = r.LeaseUntilMs
		if r.GatewayRPCAddr != "" {
			cur.GatewayRPCAddr = r.GatewayRPCAddr
		}
		cur.UpdatedAt = nowMs
		devs[r.DeviceID] = cur

		var pending *domain.DeviceRoute
		if pk, hasPK := pkMap[r.DeviceID]; hasPK {
			cp := pk
			pending = &cp
		}
		s.mu.Unlock()
		return domain.BindSessionResult{
			Generation:     cur.Generation,
			ReusedLease:    true,
			ReusedSameConn: true,
			PendingKick:    pending,
		}, nil
	}

	epMap, ok := s.epochs[uk]
	if !ok {
		epMap = make(map[string]uint64)
		s.epochs[uk] = epMap
	}
	newEpoch := epMap[r.DeviceID] + 1
	epMap[r.DeviceID] = newEpoch

	reusedLease := false
	var pendingKick *domain.DeviceRoute
	if old, exists := devs[r.DeviceID]; exists {
		if prevConnID > 0 && old.ConnID == prevConnID && (old.LeaseUntilMs == 0 || nowMs <= old.LeaseUntilMs) {
			reusedLease = true
		}
		if old.GatewayID != r.GatewayID || old.ConnID != r.ConnID {
			cp := old
			pkMap[r.DeviceID] = cp
			pendingKick = &cp
		}
	} else if pk, hasPK := pkMap[r.DeviceID]; hasPK {
		cp := pk
		pendingKick = &cp
	}

	r.Generation = newEpoch
	r.ConnIDStr = strconv.FormatUint(r.ConnID, 10)
	if r.UpdatedAt == 0 {
		r.UpdatedAt = nowMs
	}
	devs[r.DeviceID] = r
	s.gen.Add(1)
	s.mu.Unlock()

	s.notifyRouteChange(r.AppID, r.UserID, r.DeviceID)
	return domain.BindSessionResult{
		Generation:  newEpoch,
		ReusedLease: reusedLease,
		PendingKick: pendingKick,
	}, nil
}

// AckPendingKick 在旧端确认被踢后清除待踢记录；connID 与 gen 为 0 表示不校验该维度。
// 由 Gateway 的踢人回执调用；双重校验防止迟到回执误删新绑定的待踢项。
func (s *RouteStore) AckPendingKick(_ context.Context, appID string, userID uint64, deviceID string, kickedConnID uint64, kickedGen uint64) error {
	uk := domain.NewUserKey(appID, userID)
	s.mu.Lock()
	if pkMap, ok := s.pendingKicks[uk]; ok {
		if cur, exists := pkMap[deviceID]; exists {
			if (kickedConnID == 0 || cur.ConnID == kickedConnID) && (kickedGen == 0 || cur.Generation == kickedGen) {
				delete(pkMap, deviceID)
				if len(pkMap) == 0 {
					delete(s.pendingKicks, uk)
				}
			}
		}
	}
	s.mu.Unlock()
	return nil
}

// UnbindDevice 解绑设备，按 gateway/conn/gen 三重校验，防止旧连接的迟到解绑删掉新会话。
// 由 State 下线链路调用；仅在实际删除时广播路由变更。
func (s *RouteStore) UnbindDevice(_ context.Context, appID string, userID uint64, deviceID string, gatewayID string, connID uint64, generation uint64) error {
	uk := domain.NewUserKey(appID, userID)
	deleted := false
	s.mu.Lock()
	if devs, ok := s.routes[uk]; ok {
		if cur, exists := devs[deviceID]; exists {
			gwOK := gatewayID == "" || cur.GatewayID == gatewayID
			connOK := connID == 0 || cur.ConnID == connID
			genOK := generation == 0 || cur.Generation == generation
			if gwOK && connOK && genOK {
				delete(devs, deviceID)
				if len(devs) == 0 {
					delete(s.routes, uk)
				}
				s.gen.Add(1)
				deleted = true
			}
		}
	}
	s.mu.Unlock()

	if deleted {
		s.notifyRouteChange(uk.AppID, userID, deviceID)
	}
	return nil
}

// GetUserRoutes 返回用户在线设备列表，过滤封禁用户与租约过期路由。
// 由 State 单聊寻址与群分发调用；持 RLock，返回的是 DeviceRoute 值拷贝。
func (s *RouteStore) GetUserRoutes(_ context.Context, appID string, userID uint64) ([]domain.DeviceRoute, error) {
	uk := domain.NewUserKey(appID, userID)
	nowMs := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.banned[uk] {
		return nil, nil
	}
	devs := s.routes[uk]
	out := make([]domain.DeviceRoute, 0, len(devs))
	for _, r := range devs {
		if r.LeaseUntilMs > 0 && nowMs > r.LeaseUntilMs {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// BatchGetUserRoutes 是批量版寻址，一次 RLock 完成多用户查询，减少群分发时的锁竞争。
// 由群分发批量解析在线成员调用。
func (s *RouteStore) BatchGetUserRoutes(_ context.Context, appID string, userIDs []uint64) (map[uint64][]domain.DeviceRoute, error) {
	normApp := domain.NormalizeAppID(appID)
	nowMs := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[uint64][]domain.DeviceRoute, len(userIDs))
	for _, uid := range userIDs {
		uk := domain.UserKey{AppID: normApp, UserID: uid}
		if s.banned[uk] {
			continue
		}
		devs := s.routes[uk]
		if len(devs) == 0 {
			continue
		}
		list := make([]domain.DeviceRoute, 0, len(devs))
		for _, r := range devs {
			if r.LeaseUntilMs > 0 && nowMs > r.LeaseUntilMs {
				continue
			}
			list = append(list, r)
		}
		if len(list) > 0 {
			out[uid] = list
		}
	}
	return out, nil
}

// ValidateSession 校验会话(connID/代数/网关/租约)是否仍有效；Internal 会话直通。
// 由消息上行入口调用，防止被踢/过期连接继续发消息。
func (s *RouteStore) ValidateSession(_ context.Context, sess domain.Session) error {
	if sess.Internal {
		return nil
	}
	uk := domain.NewUserKey(sess.AppID, sess.UserID)
	nowMs := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.banned[uk] {
		return domain.ErrUserBanned
	}
	if sess.ConnID == 0 || sess.DeviceID == "" {
		return domain.ErrSessionRevoked
	}
	devs := s.routes[uk]
	cur, ok := devs[sess.DeviceID]
	if !ok {
		return domain.ErrSessionRevoked
	}
	if cur.ConnID != sess.ConnID || cur.Generation != sess.Generation {
		return domain.ErrSessionRevoked
	}
	if sess.GatewayID != "" && cur.GatewayID != "" && cur.GatewayID != sess.GatewayID {
		return domain.ErrSessionRevoked
	}
	if cur.LeaseUntilMs > 0 && nowMs > cur.LeaseUntilMs {
		return domain.ErrSessionRevoked
	}
	return nil
}

// RenewDeviceLeases 批量续租；设备缺失或 conn/代/网关任一不符者列入 revoked 返回。
// 由 Gateway 心跳续租调用，State 据此强制下线失联设备。
func (s *RouteStore) RenewDeviceLeases(_ context.Context, gatewayID string, items []domain.SessionLeaseItem, newLeaseUntilMs int64) ([]uint64, error) {
	nowMs := time.Now().UnixMilli()
	var revoked []uint64
	s.mu.Lock()
	for _, it := range items {
		uk := domain.NewUserKey(it.AppID, it.UserID)
		if s.banned[uk] {
			revoked = append(revoked, it.ConnID)
			continue
		}
		devs := s.routes[uk]
		cur, ok := devs[it.DeviceID]
		if !ok || (gatewayID != "" && cur.GatewayID != gatewayID) || cur.ConnID != it.ConnID || cur.Generation != it.Generation {
			revoked = append(revoked, it.ConnID)
			continue
		}
		cur.LeaseUntilMs = newLeaseUntilMs
		cur.UpdatedAt = nowMs
		devs[it.DeviceID] = cur
	}
	s.mu.Unlock()
	return revoked, nil
}

// SetUserBanned 封禁时清空该用户所有路由并递增各设备代数，使旧代数会话立即失效；
// 解封仅删除封禁标记。由风控调用，返回被强制下线的设备供通知。
func (s *RouteStore) SetUserBanned(_ context.Context, appID string, userID uint64, banned bool) ([]domain.DeviceRoute, error) {
	uk := domain.NewUserKey(appID, userID)
	var removed []domain.DeviceRoute
	s.mu.Lock()
	if banned {
		s.banned[uk] = true
		if devs, ok := s.routes[uk]; ok {
			epMap := s.epochs[uk]
			if epMap == nil {
				epMap = make(map[string]uint64)
				s.epochs[uk] = epMap
			}
			for devID, r := range devs {
				removed = append(removed, r)
				epMap[devID]++
			}
			delete(s.routes, uk)
			s.gen.Add(1)
		}
	} else {
		delete(s.banned, uk)
	}
	s.mu.Unlock()

	for _, r := range removed {
		s.notifyRouteChange(uk.AppID, r.UserID, r.DeviceID)
	}
	return removed, nil
}

// RevokeUserRoutes 主动撤销指定设备（或全部设备），递增代数并广播变更。
// 由踢人/会话撤销调用；与 SetUserBanned 不同，这里不写封禁标记。
func (s *RouteStore) RevokeUserRoutes(_ context.Context, appID string, userID uint64, deviceID string) ([]domain.DeviceRoute, error) {
	uk := domain.NewUserKey(appID, userID)
	var removed []domain.DeviceRoute
	s.mu.Lock()
	if devs, ok := s.routes[uk]; ok {
		epMap := s.epochs[uk]
		if epMap == nil {
			epMap = make(map[string]uint64)
			s.epochs[uk] = epMap
		}
		if deviceID != "" {
			if r, exists := devs[deviceID]; exists {
				removed = append(removed, r)
				delete(devs, deviceID)
				epMap[deviceID]++
			}
		} else {
			for devID, r := range devs {
				removed = append(removed, r)
				delete(devs, devID)
				epMap[devID]++
			}
		}
		if len(devs) == 0 {
			delete(s.routes, uk)
		}
		if len(removed) > 0 {
			s.gen.Add(1)
		}
	}
	s.mu.Unlock()

	for _, r := range removed {
		s.notifyRouteChange(uk.AppID, r.UserID, r.DeviceID)
	}
	return removed, nil
}

// SubscribeRouteChanges 注册路由变更回调并返回取消订阅函数；nil 回调返回空操作。
// 由需要感知路由失效的组件（如 State 缓存）调用。
func (s *RouteStore) SubscribeRouteChanges(fn func(appID string, userID uint64, deviceID string)) func() {
	if fn == nil {
		return func() {}
	}
	s.subMu.Lock()
	s.nextSub++
	id := s.nextSub
	s.subs[id] = fn
	s.subMu.Unlock()
	return func() {
		s.subMu.Lock()
		delete(s.subs, id)
		s.subMu.Unlock()
	}
}

// notifyRouteChange 先把订阅者复制到临时切片并释放 subMu，再逐个回调，
// 避免持锁回调导致订阅方重入 Subscribe 时死锁。
func (s *RouteStore) notifyRouteChange(appID string, userID uint64, deviceID string) {
	s.subMu.RLock()
	fns := make([]func(string, uint64, string), 0, len(s.subs))
	for _, fn := range s.subs {
		fns = append(fns, fn)
	}
	s.subMu.RUnlock()
	for _, fn := range fns {
		fn(appID, userID, deviceID)
	}
}

// RouteGeneration 返回全局路由代数快照；由分发方判断本地缓存是否需要刷新。
func (s *RouteStore) RouteGeneration() uint64 {
	return s.gen.Load()
}

// ============================================================
// 3. 租户隔离粘性身份四态上行幂等存储
// ============================================================

// idempEntry 是上行幂等状态机的一条记录：reserving -> retryable/accepted -> committed。
// lockUntil 是写锁到期时间，expiresAt 是整条记录的逻辑过期时间；内存版不后台清理，
// 仅在访问时按 expiresAt 判断是否命中。
type idempEntry struct {
	state       string            // 当前状态：reserving/retryable/accepted/committed
	token       string            // 预留时写入的令牌，防止旧请求误释放新锁
	serverMsgID int64             // 预留时提议的服务端消息号
	lockUntil   time.Time         // 写锁到期时间，超时后允许其他请求抢占
	expiresAt   time.Time         // 逻辑过期时间，仅在访问时判定是否命中
	ack         *domain.UplinkAck // 非 nil 表示已有受理结果，重放时直接回放
}

// IdempotencyStore 实现 domain.IdempotencyStore：四态上行幂等存储，按租户隔离的 client_msg_id 去重。
// entries 由 mu 串行保护，key 形如 appID:senderID:convID:clientMsgID。
type IdempotencyStore struct {
	mu      sync.Mutex             // 串行保护 entries
	entries map[string]*idempEntry // 幂等键 -> 状态记录
}

// NewIdempotencyStore 构造空幂等表；由内存 Bundle 装配。
func NewIdempotencyStore() *IdempotencyStore {
	return &IdempotencyStore{entries: make(map[string]*idempEntry)}
}

// idempKey 生成租户隔离的四元组幂等键，避免不同 app/发送者/会话的 client_msg_id 相互碰撞。
func idempKey(appID string, senderID uint64, convID, clientMsgID string) string {
	return fmt.Sprintf("%s:%d:%s:%s", domain.NormalizeAppID(appID), senderID, convID, clientMsgID)
}

// Reserve 实现上行幂等预留：命中 committed 直接回放 ack；命中 reserving 且在锁期内返回 InFlight；
// 否则占用写锁并记录 proposedServerMsgID。由消息上行预检调用，防止重复消息双发。
func (s *IdempotencyStore) Reserve(_ context.Context, appID string, senderID uint64, convID, clientMsgID, token string, proposedServerMsgID int64, lockTTL, recordTTL time.Duration) (domain.IdempReserveResult, error) {
	if lockTTL <= 0 {
		lockTTL = 10 * time.Second
	}
	if recordTTL <= 0 {
		recordTTL = 10 * time.Minute
	}
	now := time.Now()
	k := idempKey(appID, senderID, convID, clientMsgID)

	s.mu.Lock()
	defer s.mu.Unlock()

	// 命中未过期记录：已提交则回放 ack，在锁期内则报告 InFlight，否则抢占写锁重新预留
	if ent, ok := s.entries[k]; ok && ent.expiresAt.After(now) {
		if ent.ack != nil {
			cp := *ent.ack
			return domain.IdempReserveResult{Existing: &cp, ServerMsgID: cp.ServerMsgID}, nil
		}
		if ent.state == "reserving" && now.Before(ent.lockUntil) {
			remainingMs := (ent.lockUntil.Sub(now) + time.Millisecond - 1).Milliseconds()
			return domain.IdempReserveResult{InFlight: true, ServerMsgID: ent.serverMsgID, RetryAfterMs: remainingMs}, nil
		}
		ent.state = "reserving"
		ent.token = token
		ent.lockUntil = now.Add(lockTTL)
		ent.expiresAt = now.Add(recordTTL)
		return domain.IdempReserveResult{ServerMsgID: ent.serverMsgID}, nil
	}

	s.entries[k] = &idempEntry{
		state:       "reserving",
		token:       token,
		serverMsgID: proposedServerMsgID,
		lockUntil:   now.Add(lockTTL),
		expiresAt:   now.Add(recordTTL),
	}
	return domain.IdempReserveResult{ServerMsgID: proposedServerMsgID}, nil
}

// Release 把 reserving 释放为 retryable 以允许重试；token 不匹配时静默忽略，
// 防止旧请求的迟到释放清掉新请求的锁。由发送失败回滚调用。
func (s *IdempotencyStore) Release(_ context.Context, appID string, senderID uint64, convID, clientMsgID, token string, recordTTL time.Duration) error {
	if recordTTL <= 0 {
		recordTTL = 10 * time.Minute
	}
	now := time.Now()
	k := idempKey(appID, senderID, convID, clientMsgID)
	s.mu.Lock()
	if ent, ok := s.entries[k]; ok && ent.ack == nil && ent.state == "reserving" && (token == "" || ent.token == token) {
		ent.state = "retryable"
		ent.lockUntil = time.Time{}
		ent.expiresAt = now.Add(recordTTL)
	}
	s.mu.Unlock()
	return nil
}

// SaveAccepted 写入已接受结果；若已有成功 ack 则不覆盖，保证重放不改变首次结果。
// 由消息受理链路调用。
func (s *IdempotencyStore) SaveAccepted(_ context.Context, appID string, senderID uint64, convID, clientMsgID string, ack domain.UplinkAck, ttl time.Duration) error {
	now := time.Now()
	k := idempKey(appID, senderID, convID, clientMsgID)
	cp := ack
	s.mu.Lock()
	if ent, ok := s.entries[k]; ok && ent.expiresAt.After(now) && ent.ack != nil && ent.ack.Seq > 0 {
		s.mu.Unlock()
		return nil
	}
	s.entries[k] = &idempEntry{
		state:       "accepted",
		serverMsgID: cp.ServerMsgID,
		ack:         &cp,
		expiresAt:   now.Add(ttl),
	}
	s.mu.Unlock()
	return nil
}

// Complete 无条件落入 committed 终态并带 TTL；由发送完成回执调用。
func (s *IdempotencyStore) Complete(_ context.Context, appID string, senderID uint64, convID, clientMsgID string, ack domain.UplinkAck, ttl time.Duration) error {
	k := idempKey(appID, senderID, convID, clientMsgID)
	cp := ack
	s.mu.Lock()
	s.entries[k] = &idempEntry{
		state:       "committed",
		serverMsgID: cp.ServerMsgID,
		ack:         &cp,
		expiresAt:   time.Now().Add(ttl),
	}
	s.mu.Unlock()
	return nil
}

// ============================================================
// 4. 统一事务发号 + 逻辑绑定 + 100 条分桶 Timeline 存储（三水位 + 写围栏）
// ============================================================

// bucketDoc 是一个 100 条消息的物理分桶；Slots 以下标 (seq-1)%BucketSize 存放消息。
type bucketDoc struct {
	ID     string                 // 桶键 scopedConv:桶号
	AppID  string                 // 所属租户
	ConvID string                 // 所属会话
	Index  int64                  // 桶序号
	Slots  map[int]domain.Message // 槽内消息，按 (seq-1)%BucketSize 定位
}

// convHeadState 是单个会话的内存头，集中保存发号水位与投影水位。
// 三个水位：allocatedSeq 已分配、writtenMaxSeq 已落桶、readableSeq 连续可读；
// projectedSeq 是摘要投影检查点，skipRanges 记录被有意跳过的 seq 区间。
// writerEpoch/writeVersion 实现写者围栏，防止旧 writer 的迟到写入。
type convHeadState struct {
	projectionDueAt time.Time            // 下次应投影的时间，零值表示立即到期
	appID           string               // 所属租户
	convID          string               // 所属会话
	allocatedSeq    int64                // 已分配到的最大序号
	readableSeq     int64                // 连续可读水位，仅此之前的消息可对外可见
	projectedSeq    int64                // 已投影检查点，始终不超过 readableSeq
	writtenMaxSeq   int64                // 已落桶的最大序号
	writerEpoch     uint64               // 当前写者代数，0 表示无人持有写权
	writeVersion    uint64               // 每次写操作递增，用于乐观并发观测
	lastMsgSeq      int64                // 会话摘要对应的最新消息序号
	lastMsgBrief    string               // 会话摘要文本
	lastMsgTimeMs   int64                // 摘要消息时间戳
	diffusionMode   domain.DiffusionMode // 扩散模式：写扩散或纯读扩散
	skipRanges      []domain.SeqRange    // 已合并的跳号区间，推进可读水位时直接跳过
}

// BucketTimelineStore 实现 domain.TimelineStore 等会话时间线接口：100 条分桶 + 会话头三水位。
// buckets / heads / msgIndex / recalls 全部由 mu 保护；
// 单把互斥锁等价于 MongoDB 副本集事务，使发号、去重、落桶、推进水位原子化。
type BucketTimelineStore struct {
	recalls  map[string]domain.Message               // 待 Transfer 回放的撤回事件，id 为 scopedConv:seq
	mu       sync.RWMutex                            // 保护下方全部 map，单锁兼作事务边界
	buckets  map[string]*bucketDoc                   // 桶键 -> 物理分桶
	heads    map[string]*convHeadState               // scopedConv -> 会话头
	msgIndex map[string]map[string]domain.MsgBinding // scopedConvKey -> dedupKey -> MsgBinding
}

// NewBucketTimelineStore 构造空时间线；由内存 Bundle 装配。
func NewBucketTimelineStore() *BucketTimelineStore {
	return &BucketTimelineStore{
		buckets:  make(map[string]*bucketDoc),
		heads:    make(map[string]*convHeadState),
		msgIndex: make(map[string]map[string]domain.MsgBinding),
	}
}

// bucketKey 生成 scopedConv:桶号 的物理桶键。
func bucketKey(scopedConv string, bucketIdx int64) string {
	return fmt.Sprintf("%s:%d", scopedConv, bucketIdx)
}

// ensureHeadLocked 取或懒建会话头，调用方必须已持有 s.mu 写锁。
func (s *BucketTimelineStore) ensureHeadLocked(convKey string) (string, *convHeadState) {
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	h, ok := s.heads[sk]
	if !ok {
		h = &convHeadState{
			appID:  ck.AppID,
			convID: ck.ConvID,
		}
		s.heads[sk] = h
	}
	return sk, h
}

// checkEpochLocked 校验写代数：writerEpoch 为 0 表示调用方不参与围栏；
// 否则要求与会话头完全相等，拦截旧 writer 的迟到写入。
func (s *BucketTimelineStore) checkEpochLocked(h *convHeadState, writerEpoch uint64) error {
	if writerEpoch > 0 {
		if h.writerEpoch != writerEpoch {
			return domain.ErrStaleWriterEpoch
		}
		return nil
	}
	if h.writerEpoch > 0 {
		return domain.ErrStaleWriterEpoch
	}
	return nil
}

// BucketCount 返回当前物理桶数量，供单测断言落桶粒度。
func (s *BucketTimelineStore) BucketCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.buckets)
}

// CommitBatchTx 在单把互斥锁（等价于 MongoDB 副本集事务）内原子完成：
// 核验并自增会话头 writeVersion -> 批内去重 -> 查重历史绑定 -> 连续分配 Seq -> 写绑定表 -> Write-Once 落桶 -> 推进三水位。
// CommitBatchTx 在单锁内原子完成：校验写代数 -> 批内去重 -> 查历史绑定 -> 连续发号 -> 落桶 -> 推进三水位。
// 等价于 MongoDB 副本集事务；由 msgcore 批量提交调用。
func (s *BucketTimelineStore) CommitBatchTx(_ context.Context, req domain.CommitBatchReq) (domain.CommitBatchResult, error) {
	if len(req.Msgs) == 0 {
		return domain.CommitBatchResult{}, nil
	}
	ck := domain.NewConvKey(req.AppID, req.ConvID)
	sk := ck.String()

	s.mu.Lock()
	defer s.mu.Unlock()

	_, h := s.ensureHeadLocked(sk)
	if err := s.checkEpochLocked(h, req.WriterEpoch); err != nil {
		return domain.CommitBatchResult{}, err
	}
	h.writeVersion++

	prevReadable := h.readableSeq
	prevProjected := h.projectedSeq
	// 先把 allocatedSeq 抬到已落桶/可读水位之上，防止重建后发号回退导致重复 Seq
	if h.allocatedSeq < h.writtenMaxSeq {
		h.allocatedSeq = h.writtenMaxSeq
	}
	if h.allocatedSeq < h.readableSeq {
		h.allocatedSeq = h.readableSeq
	}

	idxMap := s.msgIndex[sk]
	if idxMap == nil {
		idxMap = make(map[string]domain.MsgBinding)
		s.msgIndex[sk] = idxMap
	}

	// 1. 批内按稳定逻辑键去重
	unique := make([]domain.Message, 0, len(req.Msgs))
	seen := make(map[string]struct{}, len(req.Msgs))
	for _, m := range req.Msgs {
		m.AppID = ck.AppID
		m.ConvID = ck.ConvID
		dk := domain.MessageDedupKey(m)
		if dk != "" {
			if _, dup := seen[dk]; dup {
				continue
			}
			seen[dk] = struct{}{}
		}
		unique = append(unique, m)
	}

	// 2. 查重绑定或从 allocatedSeq 连续分配新 Seq
	for i := range unique {
		m := &unique[i]
		dk := domain.MessageDedupKey(*m)
		if dk != "" {
			if b, exists := idxMap[dk]; exists && b.Seq > 0 {
				m.Seq = b.Seq
				if b.ServerMsgID > 0 {
					m.ServerMsgID = b.ServerMsgID
				}
				continue
			}
		}
		if m.Seq <= 0 {
			h.allocatedSeq++
			m.Seq = h.allocatedSeq
		} else if m.Seq > h.allocatedSeq {
			h.allocatedSeq = m.Seq
		}
		if dk != "" {
			idxMap[dk] = domain.MsgBinding{
				AppID:       ck.AppID,
				ConvID:      ck.ConvID,
				DedupKey:    dk,
				ServerMsgID: m.ServerMsgID,
				Seq:         m.Seq,
				Written:     true,
			}
		}
	}

	sort.SliceStable(unique, func(i, j int) bool {
		return unique[i].Seq < unique[j].Seq
	})

	// 3. 槽位 Write-Once 落桶（保留已撤回状态）
	for i := range unique {
		m := unique[i]
		if m.Seq <= 0 {
			continue
		}
		bIdx := (m.Seq - 1) / BucketSize
		slot := int((m.Seq - 1) % BucketSize)
		bKey := bucketKey(sk, bIdx)
		doc, ok := s.buckets[bKey]
		if !ok {
			doc = &bucketDoc{
				ID:     bKey,
				AppID:  ck.AppID,
				ConvID: ck.ConvID,
				Index:  bIdx,
				Slots:  make(map[int]domain.Message),
			}
			s.buckets[bKey] = doc
		}
		if existing, occupied := doc.Slots[slot]; !occupied {
			cp := m
			if len(m.Payload) > 0 {
				cp.Payload = append([]byte(nil), m.Payload...)
			}
			doc.Slots[slot] = cp
		} else {
			// 若槽位已存在（例如已被撤回），返回值也保持库中真实状态
			unique[i].Status = existing.Status
			unique[i].Payload = existing.Payload
		}
		if dk := domain.MessageDedupKey(m); dk != "" {
			if b, ok := idxMap[dk]; ok && !b.Written {
				b.Written = true
				idxMap[dk] = b
			}
		}
		if m.Seq > h.writtenMaxSeq {
			h.writtenMaxSeq = m.Seq
		}
	}

	// 4. 推进连续可读水位
	s.advanceReadableLocked(sk, h)

	if req.DiffusionMode != 0 {
		h.diffusionMode = req.DiffusionMode
	}
	// 大群纯读扩散模式在同事务内维护会话级摘要并同步推进 ProjectedSeq
	if req.UpdateHeadSummary {
		for _, m := range unique {
			if m.Seq > prevReadable && m.Seq <= h.readableSeq && m.Seq > h.lastMsgSeq {
				h.lastMsgSeq = m.Seq
				h.lastMsgBrief = domain.MakeMsgBrief(m)
				h.lastMsgTimeMs = m.CreatedAtMs
			}
		}
	}

	return domain.CommitBatchResult{
		Committed:     unique,
		PrevReadable:  prevReadable,
		NewReadable:   h.readableSeq,
		PrevProjected: prevProjected,
		NewProjected:  h.projectedSeq,
	}, nil
}

// ClaimWriterEpoch 申领新写代数，并把 (readableSeq, sealBeforeSeq] 内既无槽位又无绑定的空洞登记为 skip，
// 避免接任 writer 误把空洞当作待发序号。由写者切换流程调用。
func (s *BucketTimelineStore) ClaimWriterEpoch(_ context.Context, convKey string, sealBeforeSeq int64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sk, h := s.ensureHeadLocked(convKey)
	h.writerEpoch++
	h.writeVersion++
	newEpoch := h.writerEpoch

	targetCeil := sealBeforeSeq
	if h.allocatedSeq > targetCeil {
		targetCeil = h.allocatedSeq
	}

	// 仅处理尚未连续可读的区间：这些 seq 的空洞必须显式登记才能推进可读水位
	if targetCeil > h.readableSeq {
		boundSeqs := make(map[int64]bool)
		for _, b := range s.msgIndex[sk] {
			if b.Seq > 0 {
				boundSeqs[b.Seq] = true
			}
		}
		var rangeStart int64
		for seq := h.readableSeq + 1; seq <= targetCeil; seq++ {
			if !s.hasSlotLocked(sk, seq) && !boundSeqs[seq] {
				if rangeStart == 0 {
					rangeStart = seq
				}
			} else if rangeStart > 0 {
				h.skipRanges = appendMergeSkipRange(h.skipRanges, domain.SeqRange{From: rangeStart, To: seq - 1})
				rangeStart = 0
			}
		}
		if rangeStart > 0 {
			h.skipRanges = appendMergeSkipRange(h.skipRanges, domain.SeqRange{From: rangeStart, To: targetCeil})
		}
		if targetCeil > h.allocatedSeq {
			h.allocatedSeq = targetCeil
		}
		s.advanceReadableLocked(sk, h)
	}
	return newEpoch, nil
}

// RecordSeqSkip 是不带写代数校验的跳号入口，供内部/兼容调用。
func (s *BucketTimelineStore) RecordSeqSkip(ctx context.Context, convKey string, fromSeq, toSeq int64) error {
	return s.RecordSeqSkipWithEpoch(ctx, convKey, 0, fromSeq, toSeq)
}

// RecordSeqSkipWithEpoch 带代数校验地登记跳号区间；若区间内有已绑定或已落槽消息则拒绝，
// 防止把真实消息误标为空洞。由发号空洞修复调用。
func (s *BucketTimelineStore) RecordSeqSkipWithEpoch(_ context.Context, convKey string, writerEpoch uint64, fromSeq, toSeq int64) error {
	if fromSeq <= 0 || toSeq < fromSeq {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sk, h := s.ensureHeadLocked(convKey)
	if writerEpoch > 0 && h.writerEpoch != writerEpoch {
		return domain.ErrStaleWriterEpoch
	}
	// 强校验目标区间未被任何已绑定或已落槽位的真实消息占用
	boundSeqs := make(map[int64]bool)
	for _, b := range s.msgIndex[sk] {
		if b.Seq >= fromSeq && b.Seq <= toSeq {
			boundSeqs[b.Seq] = true
		}
	}
	for seq := fromSeq; seq <= toSeq; seq++ {
		if boundSeqs[seq] || s.hasSlotLocked(sk, seq) {
			return fmt.Errorf("cannot skip occupied or bound seq %d", seq)
		}
	}
	h.writeVersion++
	if toSeq > h.allocatedSeq {
		h.allocatedSeq = toSeq
	}
	h.skipRanges = appendMergeSkipRange(h.skipRanges, domain.SeqRange{From: fromSeq, To: toSeq})
	s.advanceReadableLocked(sk, h)
	return nil
}

// LookupMsgBindings 批量查去重键对应的已绑定 Seq；由提交前查重调用，持 RLock。
func (s *BucketTimelineStore) LookupMsgBindings(_ context.Context, convKey string, dedupKeys []string) (map[string]domain.MsgBinding, error) {
	if len(dedupKeys) == 0 {
		return nil, nil
	}
	sk := domain.ParseConvKey(convKey).String()
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx := s.msgIndex[sk]
	if len(idx) == 0 {
		return nil, nil
	}
	out := make(map[string]domain.MsgBinding)
	for _, k := range dedupKeys {
		if b, ok := idx[k]; ok && b.Seq > 0 {
			out[k] = b
		}
	}
	return out, nil
}

// BindMsgBindings 预绑定去重键到 Seq；已绑定者直接复用，避免重复发号。
// 由批量发号流程调用。
func (s *BucketTimelineStore) BindMsgBindings(_ context.Context, convKey string, writerEpoch uint64, proposed map[string]domain.MsgBinding) (map[string]domain.MsgBinding, error) {
	if len(proposed) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sk, h := s.ensureHeadLocked(convKey)
	if err := s.checkEpochLocked(h, writerEpoch); err != nil {
		return nil, err
	}
	h.writeVersion++
	ck := domain.ParseConvKey(sk)

	idx, ok := s.msgIndex[sk]
	if !ok {
		idx = make(map[string]domain.MsgBinding, len(proposed))
		s.msgIndex[sk] = idx
	}
	out := make(map[string]domain.MsgBinding, len(proposed))
	for dk, b := range proposed {
		if existing, exists := idx[dk]; exists && existing.Seq > 0 {
			out[dk] = existing
			continue
		}
		b.AppID = ck.AppID
		b.ConvID = ck.ConvID
		b.DedupKey = dk
		if b.Seq > h.allocatedSeq {
			h.allocatedSeq = b.Seq
		}
		idx[dk] = b
		out[dk] = b
	}
	return out, nil
}

// BatchAppend 是不带写代数校验的追加入口。
func (s *BucketTimelineStore) BatchAppend(ctx context.Context, convKey string, msgs []domain.Message) error {
	return s.BatchAppendWithEpoch(ctx, convKey, 0, msgs)
}

// BatchAppendWithEpoch 带代数校验地把消息写入槽位，并同步绑定表、writtenMaxSeq 与可读水位。
// 由 Transfer 落库管道调用；槽位 Write-Once，已占用的槽不覆盖。
func (s *BucketTimelineStore) BatchAppendWithEpoch(_ context.Context, convKey string, writerEpoch uint64, msgs []domain.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sk, h := s.ensureHeadLocked(convKey)
	if writerEpoch > 0 {
		if h.writerEpoch != writerEpoch {
			return domain.ErrStaleWriterEpoch
		}
	} else if h.writerEpoch > 0 {
		return domain.ErrStaleWriterEpoch
	}
	h.writeVersion++
	ck := domain.ParseConvKey(sk)

	idx := s.msgIndex[sk]
	if idx == nil {
		idx = make(map[string]domain.MsgBinding, len(msgs))
		s.msgIndex[sk] = idx
	}

	for _, m := range msgs {
		if m.Seq <= 0 {
			continue
		}
		if m.AppID == "" {
			m.AppID = ck.AppID
		}
		if m.ConvID == "" {
			m.ConvID = ck.ConvID
		}
		bIdx := (m.Seq - 1) / BucketSize
		slot := int((m.Seq - 1) % BucketSize)
		bKey := bucketKey(sk, bIdx)

		doc, ok := s.buckets[bKey]
		if !ok {
			doc = &bucketDoc{
				ID:     bKey,
				AppID:  ck.AppID,
				ConvID: ck.ConvID,
				Index:  bIdx,
				Slots:  make(map[int]domain.Message),
			}
			s.buckets[bKey] = doc
		}

		if _, slotOccupied := doc.Slots[slot]; !slotOccupied {
			cp := m
			if len(m.Payload) > 0 {
				cp.Payload = append([]byte(nil), m.Payload...)
			}
			doc.Slots[slot] = cp
		}

		if dk := domain.MessageDedupKey(m); dk != "" {
			if prev, exists := idx[dk]; exists {
				prev.Written = true
				idx[dk] = prev
			} else {
				idx[dk] = domain.MsgBinding{
					AppID:       ck.AppID,
					ConvID:      ck.ConvID,
					DedupKey:    dk,
					ServerMsgID: m.ServerMsgID,
					Seq:         m.Seq,
					Written:     true,
				}
			}
		}
		if m.Seq > h.writtenMaxSeq {
			h.writtenMaxSeq = m.Seq
		}
		if m.Seq > h.allocatedSeq {
			h.allocatedSeq = m.Seq
		}
	}

	s.advanceReadableLocked(sk, h)
	return nil
}

// hasSlotLocked 判断某 seq 的槽位是否已落消息，调用方须持锁。
func (s *BucketTimelineStore) hasSlotLocked(scopedConv string, seq int64) bool {
	if seq <= 0 {
		return false
	}
	bIdx := (seq - 1) / BucketSize
	slot := int((seq - 1) % BucketSize)
	doc, ok := s.buckets[bucketKey(scopedConv, bIdx)]
	if !ok {
		return false
	}
	_, exists := doc.Slots[slot]
	return exists
}

// advanceReadableLocked 从当前可读水位向后连续推进，遇 skip 区间直接跳过；
// 只有连续可读的消息才可对外可见，防止中间空洞造成拉取乱序。
func (s *BucketTimelineStore) advanceReadableLocked(scopedConv string, h *convHeadState) {
	cur := h.readableSeq
	for {
		next := cur + 1
		// 落在 skip 区间时直接把水位跳到区间末尾，避免逐槽扫描空位
		if jumpTo, skipped := matchSkipRange(h.skipRanges, next); skipped {
			cur = jumpTo
			continue
		}
		if s.hasSlotLocked(scopedConv, next) {
			cur = next
			continue
		}
		break
	}
	if cur > h.readableSeq {
		h.readableSeq = cur
		if h.projectionDueAt.IsZero() {
			h.projectionDueAt = time.Now()
		}
		if len(h.skipRanges) > 0 {
			pruned := h.skipRanges[:0]
			for _, r := range h.skipRanges {
				if r.To > cur {
					pruned = append(pruned, r)
				}
			}
			h.skipRanges = pruned
		}
	}
}

// appendMergeSkipRange 插入一个跳过区间并按 From/To 排序合并相邻或重叠区间，避免区间膨胀。
func appendMergeSkipRange(list []domain.SeqRange, r domain.SeqRange) []domain.SeqRange {
	if r.To < r.From {
		return list
	}
	list = append(list, r)
	sort.Slice(list, func(i, j int) bool {
		if list[i].From != list[j].From {
			return list[i].From < list[j].From
		}
		return list[i].To < list[j].To
	})
	merged := list[:0]
	for _, cur := range list {
		if len(merged) == 0 || cur.From > merged[len(merged)-1].To+1 {
			merged = append(merged, cur)
		} else if cur.To > merged[len(merged)-1].To {
			merged[len(merged)-1].To = cur.To
		}
	}
	return merged
}

// matchSkipRange 查找 seq 落在哪个跳过区间，命中则返回该区间右端供水位直接跳转。
func matchSkipRange(list []domain.SeqRange, seq int64) (int64, bool) {
	for _, r := range list {
		if seq >= r.From && seq <= r.To {
			return r.To, true
		}
	}
	return 0, false
}

// ReadRange 按 (afterSeq, untilSeq] 与 limit 顺序读取时间线；
// 只在 [startBucket, endBucket] 扫描槽位，避免全表遍历；由消息拉取调用。
func (s *BucketTimelineStore) ReadRange(_ context.Context, convKey string, afterSeq, untilSeq int64, limit int) ([]domain.Message, error) {
	afterSeq = max(afterSeq, 0)
	if limit <= 0 || untilSeq <= afterSeq {
		return nil, nil
	}
	sk := domain.ParseConvKey(convKey).String()
	startSeq := afterSeq + 1
	startBucket := (startSeq - 1) / BucketSize
	endBucket := (untilSeq - 1) / BucketSize

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]domain.Message, 0, limit)
	for bIdx := startBucket; bIdx <= endBucket && len(out) < limit; bIdx++ {
		doc, ok := s.buckets[bucketKey(sk, bIdx)]
		if !ok {
			continue
		}
		slotStart := 0
		if bIdx == startBucket {
			slotStart = int((startSeq - 1) % BucketSize)
		}
		slotEnd := BucketSize - 1
		if bIdx == endBucket {
			slotEnd = int((untilSeq - 1) % BucketSize)
		}
		for slot := slotStart; slot <= slotEnd && len(out) < limit; slot++ {
			if m, exists := doc.Slots[slot]; exists {
				out = append(out, m)
			}
		}
	}
	return out, nil
}

// MarkRecalled 的公开入口，加锁后委派给 markRecalledLocked。
func (s *BucketTimelineStore) MarkRecalled(_ context.Context, convKey string, seq int64, serverMsgID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markRecalledLocked(convKey, seq, serverMsgID)
}

// markRecalledLocked 把目标消息标为已撤回并清空 payload，校验 serverMsgID 防止误撤；
// 若该消息正是会话摘要则改写为撤回占位。调用方须持写锁。
func (s *BucketTimelineStore) markRecalledLocked(convKey string, seq int64, serverMsgID int64) error {
	if seq <= 0 {
		return errors.New("invalid seq")
	}
	sk := domain.ParseConvKey(convKey).String()
	bIdx := (seq - 1) / BucketSize
	slot := int((seq - 1) % BucketSize)
	doc, ok := s.buckets[bucketKey(sk, bIdx)]
	if !ok {
		return errors.New("message bucket not found")
	}
	m, exists := doc.Slots[slot]
	if !exists || (serverMsgID > 0 && m.ServerMsgID != serverMsgID) {
		return errors.New("message not found")
	}
	m.Status = domain.MsgStatusRecalled
	m.Payload = nil
	doc.Slots[slot] = m
	if h := s.heads[sk]; h != nil && h.lastMsgSeq == seq {
		h.lastMsgBrief = "[消息已撤回]"
	}
	return nil
}

// PersistRecall 落撤回事件到待处理表供 Transfer 回放；同一 id 只保留首次事件。
func (s *BucketTimelineStore) PersistRecall(_ context.Context, convKey string, targetSeq, targetMsgID int64, event domain.Message) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.markRecalledLocked(convKey, targetSeq, targetMsgID); err != nil {
		return "", err
	}
	id := fmt.Sprintf("%s:%d", domain.ParseConvKey(convKey).String(), targetSeq)
	if s.recalls == nil {
		s.recalls = make(map[string]domain.Message)
	}
	if _, exists := s.recalls[id]; !exists {
		s.recalls[id] = event
	}
	return id, nil
}

// ListPendingRecalls 按 limit 扫描待回放撤回事件；内存版无持久化游标，遍历 map 顺序不保证稳定。
func (s *BucketTimelineStore) ListPendingRecalls(_ context.Context, limit int) ([]domain.PendingRecall, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	pending := make([]domain.PendingRecall, 0, min(max(limit, 0), len(s.recalls)))
	for id, event := range s.recalls {
		if len(pending) >= limit {
			break
		}
		pending = append(pending, domain.PendingRecall{ID: id, Event: event})
	}
	return pending, nil
}

// CompleteRecall 删除已回放完成的撤回事件。
func (s *BucketTimelineStore) CompleteRecall(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.recalls, id)
	return nil
}

// GetConvHead 返回会话可读水位；SeqAllocator 在缓存 miss 时调用它做冷启动兜底。
func (s *BucketTimelineStore) GetConvHead(_ context.Context, convKey string) (int64, error) {
	sk := domain.ParseConvKey(convKey).String()
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := s.heads[sk]
	if h == nil {
		return 0, nil
	}
	return h.readableSeq, nil
}

// GetConvHeadMeta 返回会话头完整快照；会话不存在时返回带 AppID/ConvID 的零值头。
func (s *BucketTimelineStore) GetConvHeadMeta(_ context.Context, convKey string) (domain.ConvHeadMeta, error) {
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	s.mu.RLock()
	defer s.mu.RUnlock()
	h := s.heads[sk]
	if h == nil {
		return domain.ConvHeadMeta{AppID: ck.AppID, ConvID: ck.ConvID}, nil
	}
	return toHeadMeta(h), nil
}

// toHeadMeta 把内部 head 状态拷贝为 domain.ConvHeadMeta，避免把内部指针暴露给调用方。
func toHeadMeta(h *convHeadState) domain.ConvHeadMeta {
	return domain.ConvHeadMeta{
		AppID:         h.appID,
		ConvID:        h.convID,
		AllocatedSeq:  h.allocatedSeq,
		ReadableSeq:   h.readableSeq,
		ProjectedSeq:  h.projectedSeq,
		WrittenMaxSeq: h.writtenMaxSeq,
		WriterEpoch:   h.writerEpoch,
		WriteVersion:  h.writeVersion,
		LastMsgSeq:    h.lastMsgSeq,
		LastMsgBrief:  h.lastMsgBrief,
		LastMsgTimeMs: h.lastMsgTimeMs,
		DiffusionMode: h.diffusionMode,
	}
}

// BatchGetConvHeads 批量取可读水位，未建立会话头的 key 不出现在结果中。
func (s *BucketTimelineStore) BatchGetConvHeads(_ context.Context, convKeys []string) (map[string]int64, error) {
	out := make(map[string]int64, len(convKeys))
	if len(convKeys) == 0 {
		return out, nil
	}
	s.mu.RLock()
	for _, rawKey := range convKeys {
		sk := domain.ParseConvKey(rawKey).String()
		if h := s.heads[sk]; h != nil && h.readableSeq > 0 {
			out[rawKey] = h.readableSeq
		}
	}
	s.mu.RUnlock()
	return out, nil
}

// BatchGetConvHeadMetas 批量取会话头快照，供投影扫描等批量场景使用。
func (s *BucketTimelineStore) BatchGetConvHeadMetas(_ context.Context, convKeys []string) (map[string]domain.ConvHeadMeta, error) {
	out := make(map[string]domain.ConvHeadMeta, len(convKeys))
	if len(convKeys) == 0 {
		return out, nil
	}
	s.mu.RLock()
	for _, rawKey := range convKeys {
		ck := domain.ParseConvKey(rawKey)
		sk := ck.String()
		if h := s.heads[sk]; h != nil {
			out[rawKey] = toHeadMeta(h)
		}
	}
	s.mu.RUnlock()
	return out, nil
}

// AdvanceConvHead 由外部推进 writtenMaxSeq/allocatedSeq 并重算可读水位；
// 用于把非本 store 产生的水位同步进来。
func (s *BucketTimelineStore) AdvanceConvHead(_ context.Context, convKey string, seq int64) error {
	s.mu.Lock()
	sk, h := s.ensureHeadLocked(convKey)
	if seq > h.writtenMaxSeq {
		h.writtenMaxSeq = seq
	}
	if seq > h.allocatedSeq {
		h.allocatedSeq = seq
	}
	s.advanceReadableLocked(sk, h)
	s.mu.Unlock()
	return nil
}

// 投影落后时保留 projectionDueAt 供 ListUnprojectedConvs 扫描重试。
// AdvanceProjectedSeq 仅单向推进已投影检查点（不超过 readableSeq，且绝不触碰 writerEpoch）。
func (s *BucketTimelineStore) AdvanceProjectedSeq(_ context.Context, convKey string, projectedSeq int64) error {
	if projectedSeq <= 0 {
		return nil
	}
	s.mu.Lock()
	_, h := s.ensureHeadLocked(convKey)
	target := projectedSeq
	if target > h.readableSeq {
		target = h.readableSeq
	}
	if target > h.projectedSeq {
		h.projectedSeq = target
		h.projectionDueAt = time.Time{}
		if target < h.readableSeq {
			h.projectionDueAt = time.Now()
		}
	}
	s.mu.Unlock()
	return nil
}

// 下面这个函数实际是 PostponeProjection：延迟指定会话的投影重试时间。
// 仅当 projectedSeq 与传入值一致且仍落后时才改期，避免覆盖并发推进后的新进度。
// ListUnprojectedConvs 扫描返回满足 projected_seq < readable_seq 的待恢复会话头。
func (s *BucketTimelineStore) PostponeProjection(_ context.Context, convKey string, projectedSeq int64, retryAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.heads[domain.ParseConvKey(convKey).String()]
	if h != nil && h.projectedSeq == projectedSeq && h.readableSeq > projectedSeq && h.projectionDueAt.Before(retryAt) {
		h.projectionDueAt = retryAt
	}
	return nil
}

// ListUnprojectedConvs 按 projectionDueAt 升序返回到期的未投影会话；
// 由后台投影任务调用以恢复宕机中断的摘要投影。
func (s *BucketTimelineStore) ListUnprojectedConvs(_ context.Context, limit int) ([]domain.ConvHeadMeta, error) {
	if limit <= 0 {
		limit = 100
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now()
	var pending []*convHeadState
	for _, h := range s.heads {
		if h.projectedSeq < h.readableSeq && !h.projectionDueAt.After(now) {
			pending = append(pending, h)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].projectionDueAt.Before(pending[j].projectionDueAt) })
	var out []domain.ConvHeadMeta
	for _, h := range pending[:min(limit, len(pending))] {
		out = append(out, toHeadMeta(h))
	}
	return out, nil
}

// SeqAllocator 实现 domain.SeqAllocator：按步长批量发号，模拟 Redis Lua + MongoDB 水位兜底。
// cacheCur 是当前已发到何处，durableAlloc 是按步长对齐的持久化水位；
// 每次 Malloc 都读取 Timeline 的 GetConvHead 做兜底，保证故障切换后序号单调不回退。
type SeqAllocator struct {
	mu           sync.Mutex           // 串行保护下方三个 map 与 runID
	step         int64                // 每次跳跃的步长，缺省 1000
	timeline     domain.TimelineStore // 冷启动/缓存失效时的水位兜底，nil 时不查
	durableAlloc map[string]int64     // 按步长对齐的持久化水位上限
	cacheCur     map[string]int64     // 本进程已发到的最大序号
	runID        string               // 模拟 Redis 实例标识，故障转移时更换
}

// NewSeqAllocator 构造内存发号器：step 缺省 1000，runID 模拟 Redis 实例标识。
// 由内存 Bundle 装配，timeline 可为 nil（此时无水位兜底）。
func NewSeqAllocator(timeline domain.TimelineStore, step int64) *SeqAllocator {
	if step <= 0 {
		step = 1000
	}
	return &SeqAllocator{
		step:         step,
		timeline:     timeline,
		durableAlloc: make(map[string]int64),
		cacheCur:     make(map[string]int64),
		runID:        "redis-run-1",
	}
}

// Malloc 按步长批量发号，返回 [start, end]。
// 每次先读 Timeline 的 GetConvHead 作为持久化水位；若本地缓存落后则从 max(durable, cache)+step 跳跃，
// 并用 RecordSeqSkip 登记跳过的区间，保证故障切换后序号单调不回退。由 msgcore 发号调用。
func (a *SeqAllocator) Malloc(ctx context.Context, convKey string, count int64) (int64, int64, error) {
	if count <= 0 {
		return 0, 0, errors.New("count must be positive")
	}
	sk := domain.ParseConvKey(convKey).String()
	a.mu.Lock()
	var durable int64
	if a.timeline != nil {
		if head, err := a.timeline.GetConvHead(ctx, sk); err == nil {
			durable = head
		}
	}

	var jumpFrom, jumpTo int64
	cur, ok := a.cacheCur[sk]
	// 缓存缺失或落后于 Timeline 水位时重新跳跃取段，这是防回退的关键分支
	if !ok || cur < durable {
		base := a.durableAlloc[sk]
		if durable > base {
			base = durable
		}
		if cur > base {
			base = cur
		}
		if base > 0 {
			jumpFrom = 1
			if durable > 0 {
				jumpFrom = durable + 1
			}
			cur = base + a.step
			jumpTo = cur
		} else {
			cur = 0
		}
		a.cacheCur[sk] = cur
	}

	start := cur + 1
	end := cur + count
	a.cacheCur[sk] = end

	// 按步长向上对齐持久化水位，使下次冷启动能从安全高位继续
	if end > a.durableAlloc[sk] {
		nextCeiling := ((end / a.step) + 1) * a.step
		a.durableAlloc[sk] = nextCeiling
	}
	a.mu.Unlock()

	// 把跳过的区间登记为 skip，否则这些 seq 会被误判为待落库消息
	if jumpFrom > 0 && jumpTo >= jumpFrom && a.timeline != nil {
		if err := a.timeline.RecordSeqSkip(ctx, sk, jumpFrom, jumpTo); err != nil {
			return 0, 0, err
		}
	}
	return start, end, nil
}

// CurrentMax 返回当前已发号水位；本地无缓存时回退查询 Timeline。
func (a *SeqAllocator) CurrentMax(ctx context.Context, convKey string) (int64, error) {
	sk := domain.ParseConvKey(convKey).String()
	a.mu.Lock()
	if cur, ok := a.cacheCur[sk]; ok {
		a.mu.Unlock()
		return cur, nil
	}
	a.mu.Unlock()
	if a.timeline != nil {
		return a.timeline.GetConvHead(ctx, sk)
	}
	return 0, nil
}

// SimulateRedisFailover 清空本地缓存并更换 runID，模拟 Redis 故障转移，
// 用于单测验证新实例不会分配到比旧实例更小的序号。
func (a *SeqAllocator) SimulateRedisFailover(newRunID string) {
	a.mu.Lock()
	a.cacheCur = make(map[string]int64)
	a.runID = newRunID
	a.mu.Unlock()
}

// ============================================================
// 6. 分区所有权感知事件总线（支持 Assigned / Revoked / Lost 生命周期与围栏即停）
// ============================================================

// PartitionedEventBus 实现 domain.EventBus：按分区并行、按 key 保序的内存事件总线。
// partitions 是每分区带缓冲 channel；hooks / partCancels 由 hookMu 保护，
// 用于模拟 Kafka 消费组的 Assigned / Revoked / Lost 生命周期。
type PartitionedEventBus struct {
	partitions []chan busItem     // 每分区一个带缓冲 channel，容量 4096
	maxBatch   int                // 单批最大条数，达到即触发刷批
	maxWait    time.Duration      // 定时刷批的间隔
	ctx        context.Context    // 总线生命周期上下文
	cancel     context.CancelFunc // 触发全局停止
	wg         sync.WaitGroup     // 等待所有分区 worker 退出

	hookMu      sync.RWMutex                   // 保护 hooks/partCancels
	hooks       domain.PartitionLifecycleHooks // 分区生命周期回调集合
	partCancels map[int32]context.CancelFunc   // 分区 ID -> 取消函数，用于模拟撤销/丢失
}

// busItem 是进入分区队列的最小单元，key 决定分区与保序分组。
type busItem struct {
	key string         // 分区键，同 key 消息落在同一分区从而保序
	msg domain.Message // 消息体
}

// NewPartitionedEventBus 构造按分区的缓冲通道；缺省 16 分区、批 100、等待 10ms。
func NewPartitionedEventBus(numPartitions, maxBatch int, maxWait time.Duration) *PartitionedEventBus {
	if numPartitions <= 0 {
		numPartitions = 16
	}
	if maxBatch <= 0 {
		maxBatch = 100
	}
	if maxWait <= 0 {
		maxWait = 10 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &PartitionedEventBus{
		partitions:  make([]chan busItem, numPartitions),
		maxBatch:    maxBatch,
		maxWait:     maxWait,
		ctx:         ctx,
		cancel:      cancel,
		partCancels: make(map[int32]context.CancelFunc),
	}
	for i := range b.partitions {
		b.partitions[i] = make(chan busItem, 4096)
	}
	return b
}

// PartitionForKey 用 FNV-1a 取模定位分区，保证相同 key 总落在同一分区从而保序。
func (b *PartitionedEventBus) PartitionForKey(partitionKey string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(partitionKey))
	return int32(h.Sum32() % uint32(len(b.partitions)))
}

// Publish 按 key 把消息非阻塞入队；ctx 取消或总线关闭时返回错误。
// 由上行消息链路调用，解耦生产与消费。
func (b *PartitionedEventBus) Publish(ctx context.Context, partitionKey string, msg domain.Message) error {
	idx := b.PartitionForKey(partitionKey)
	select {
	case b.partitions[idx] <- busItem{key: partitionKey, msg: msg}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return errors.New("eventbus closed")
	}
}

// Subscribe 是无生命周期钩子的订阅入口，按 (partitionKey, batch) 回调。
func (b *PartitionedEventBus) Subscribe(ctx context.Context, handler func(ctx context.Context, partitionKey string, batch []domain.Message) error) error {
	return b.SubscribeWithLifecycle(ctx, domain.PartitionLifecycleHooks{}, func(ctx context.Context, _ int32, partitionKey string, batch []domain.Message) error {
		return handler(ctx, partitionKey, batch)
	})
}

// SubscribeWithLifecycle 为每个分区启动 worker 并触发 OnAssigned 回调，
// 供消费端感知分区所有权变化；由 Transfer 消费端调用。
func (b *PartitionedEventBus) SubscribeWithLifecycle(
	ctx context.Context,
	hooks domain.PartitionLifecycleHooks,
	handler func(ctx context.Context, partition int32, partitionKey string, batch []domain.Message) error,
) error {
	assigned := make([]int32, len(b.partitions))
	b.hookMu.Lock()
	b.hooks = hooks
	for i := range b.partitions {
		pID := int32(i)
		assigned[i] = pID
		pCtx, pCancel := context.WithCancel(ctx)
		b.partCancels[pID] = pCancel
		b.startPartitionWorker(pCtx, pID, b.partitions[i], handler)
	}
	b.hookMu.Unlock()

	if hooks.OnAssigned != nil {
		hooks.OnAssigned(assigned)
	}
	return nil
}

// startPartitionWorker 按 key 聚合批次，达到 maxBatch 或 tick 到期时刷盘；
// 遇 ErrStaleWriterEpoch / ErrPartitionOwnershipLost 立即停止当前分区，严禁原地重试反抢代数。
func (b *PartitionedEventBus) startPartitionWorker(
	pCtx context.Context,
	partID int32,
	pCh chan busItem,
	handler func(ctx context.Context, partition int32, partitionKey string, batch []domain.Message) error,
) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		order := make([]string, 0, 8)
		pending := make(map[string][]domain.Message)
		ticker := time.NewTicker(b.maxWait)
		defer ticker.Stop()

		runWithRetry := func(k string, batch []domain.Message) bool {
			backoff := 5 * time.Millisecond
			for {
				cp := make([]domain.Message, len(batch))
				copy(cp, batch)
				err := handler(pCtx, partID, k, cp)
				if err == nil {
					return true
				}
				// 失去写代数或分区所有权时必须立即终止当前分区消费，严禁原地重试反抢代数！
				if errors.Is(err, domain.ErrStaleWriterEpoch) || errors.Is(err, domain.ErrPartitionOwnershipLost) {
					return false
				}
				select {
				case <-pCtx.Done():
					return false
				case <-b.ctx.Done():
					return false
				case <-time.After(backoff):
					if backoff < 100*time.Millisecond {
						backoff *= 2
					}
				}
			}
		}

		flushKey := func(k string) {
			batch := pending[k]
			if len(batch) == 0 {
				return
			}
			delete(pending, k)
			for i, okKey := range order {
				if okKey == k {
					order = append(order[:i], order[i+1:]...)
					break
				}
			}
			runWithRetry(k, batch)
		}
		flushAll := func() {
			keys := append([]string(nil), order...)
			for _, k := range keys {
				flushKey(k)
			}
		}

		for {
			select {
			case it := <-pCh:
				if _, exists := pending[it.key]; !exists {
					order = append(order, it.key)
				}
				pending[it.key] = append(pending[it.key], it.msg)
				if len(pending[it.key]) >= b.maxBatch {
					flushKey(it.key)
				}
			case <-ticker.C:
				flushAll()
			case <-pCtx.Done():
				return
			case <-b.ctx.Done():
				flushAll()
				return
			}
		}
	}()
}

// SimulatePartitionRevoke 模拟消费组正常撤销分区。
// SimulatePartitionRevoke 模拟消费组正常撤销分区：取消对应 worker 并触发 OnRevoked。
func (b *PartitionedEventBus) SimulatePartitionRevoke(ctx context.Context, partitions ...int32) {
	b.hookMu.Lock()
	hooks := b.hooks
	for _, p := range partitions {
		if cancel, ok := b.partCancels[p]; ok {
			cancel()
			delete(b.partCancels, p)
		}
	}
	b.hookMu.Unlock()
	if hooks.OnRevoked != nil {
		hooks.OnRevoked(ctx, partitions)
	}
}

// SimulatePartitionLost 模拟消费组异常丢失分区所有权。
// SimulatePartitionLost 模拟异常丢失分区所有权：取消 worker 并触发 OnLost。
func (b *PartitionedEventBus) SimulatePartitionLost(partitions ...int32) {
	b.hookMu.Lock()
	hooks := b.hooks
	for _, p := range partitions {
		if cancel, ok := b.partCancels[p]; ok {
			cancel()
			delete(b.partCancels, p)
		}
	}
	b.hookMu.Unlock()
	if hooks.OnLost != nil {
		hooks.OnLost(partitions)
	}
}

// Stop 取消总线上下文并等待所有分区 worker 退出，保证优雅关闭不丢在途批次。
func (b *PartitionedEventBus) Stop() {
	b.cancel()
	b.wg.Wait()
}

// ============================================================
// 7. 租户隔离会话、成员代数、单向扩散模式、幂等摘要投影与稀疏 @ 存储
// ============================================================

// ConvStore 实现 domain.ConvStore：租户隔离的群元数据、成员代数、用户会话状态与稀疏 @ 索引。
// 全部状态由 mu 保护：groups 群表、everMaxEp 历史最高成员代数、
// userConvs 用户会话三游标、mentions 大群 @ 的 seq 集合。
// 与 mysqlstore.ConvStore 字段一一对应，但这里没有事务与持久化，靠单锁保证原子性。
type ConvStore struct {
	mu        sync.RWMutex                         // 保护 groups/everMaxEp/userConvs/mentions
	groups    map[domain.ConvKey]*domain.GroupMeta // 会话键 -> 群元数据
	everMaxEp map[domain.ConvKey]map[uint64]uint64 // 记录历史成员最高代数，重入群时严格 +1
	userConvs map[domain.UserKey]map[string]domain.UserConvState
	mentions  map[domain.UserKey]map[string]map[int64]struct{} // 大群稀疏 @ 索引：UserKey -> convID -> set(seq)
}

// NewConvStore 构造空会话存储；由内存 Bundle 装配。
func NewConvStore() *ConvStore {
	return &ConvStore{
		groups:    make(map[domain.ConvKey]*domain.GroupMeta),
		everMaxEp: make(map[domain.ConvKey]map[uint64]uint64),
		userConvs: make(map[domain.UserKey]map[string]domain.UserConvState),
		mentions:  make(map[domain.UserKey]map[string]map[int64]struct{}),
	}
}

// nextMemberEpochLocked 递增成员历史最高代数，保证退群后重入群时代数严格 +1，
// 从而让退群前的迟到摘要任务被 CAS 拦截。调用方须持写锁。
func (s *ConvStore) nextMemberEpochLocked(ck domain.ConvKey, uid uint64) uint64 {
	m, ok := s.everMaxEp[ck]
	if !ok {
		m = make(map[uint64]uint64)
		s.everMaxEp[ck] = m
	}
	m[uid]++
	return m[uid]
}

// EnsurePrivateConv 为单聊双方懒建会话行，已存在则不覆盖；
// 由单聊首条消息或会话列表入口调用。
func (s *ConvStore) EnsurePrivateConv(_ context.Context, appID string, u1, u2 uint64) (string, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.PrivateConvID(u1, u2)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, uid := range []uint64{u1, u2} {
		uk := domain.NewUserKey(normApp, uid)
		m := s.ensureUserMapLocked(uk)
		if _, exists := m[convID]; !exists {
			m[convID] = domain.UserConvState{
				AppID:             normApp,
				UserID:            uid,
				ConvID:            convID,
				ConvType:          domain.ConvTypePrivate,
				MemberStatus:      domain.MemberStatusActive,
				MembershipVersion: 1,
			}
		}
	}
	return convID, nil
}

// CreateOrUpdateGroup 建群或合并成员列表；成员数超过 200 自动转纯读扩散并记录切换水位，
// 新成员以 currentConvMaxSeq 为入群水位，由群管理链路调用。
func (s *ConvStore) CreateOrUpdateGroup(_ context.Context, appID, groupID string, memberIDs []uint64, currentConvMaxSeq int64) (domain.GroupMeta, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.GroupConvID(groupID)
	ck := domain.NewConvKey(normApp, convID)

	s.mu.Lock()
	defer s.mu.Unlock()

	gm, ok := s.groups[ck]
	if !ok {
		mode := domain.DiffusionWrite
		if len(memberIDs) > 200 {
			mode = domain.DiffusionRead
		}
		gm = &domain.GroupMeta{
			AppID:         normApp,
			GroupID:       groupID,
			ConvID:        convID,
			MemberVersion: 1,
			Members:       make(map[uint64]int64, len(memberIDs)),
			MemberEpochs:  make(map[uint64]uint64, len(memberIDs)),
			DiffusionMode: mode,
		}
		s.groups[ck] = gm
	} else {
		gm.MemberVersion++
		if gm.DiffusionMode == domain.DiffusionWrite && len(memberIDs) > 200 {
			gm.DiffusionMode = domain.DiffusionRead
			gm.ModeSwitchSeq = currentConvMaxSeq
		}
	}
	for _, uid := range memberIDs {
		if _, exists := gm.Members[uid]; !exists {
			ep := s.nextMemberEpochLocked(ck, uid)
			gm.Members[uid] = currentConvMaxSeq
			gm.MemberEpochs[uid] = ep
			uk := domain.NewUserKey(normApp, uid)
			m := s.ensureUserMapLocked(uk)
			st := m[convID]
			st.AppID = normApp
			st.UserID = uid
			st.ConvID = convID
			st.ConvType = domain.ConvTypeGroup
			st.MemberStatus = domain.MemberStatusActive
			st.MembershipVersion = ep
			st.MinSeq = currentConvMaxSeq
			st.MaxSeq = 0
			if currentConvMaxSeq > st.HasReadSeq {
				st.HasReadSeq = currentConvMaxSeq
			}
			if currentConvMaxSeq > st.SummarySeq {
				st.SummarySeq = currentConvMaxSeq
			}
			m[convID] = st
		}
	}
	return cloneGroupMeta(gm), nil
}

// AddGroupMember 递增群与成员代数，把入群水位写入用户会话的 min/read/summary 三游标，
// 并保留原有置顶/免打扰设置；由群管理链路调用。
func (s *ConvStore) AddGroupMember(_ context.Context, appID, groupID string, uid uint64, joinSeq int64) (uint64, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.GroupConvID(groupID)
	ck := domain.NewConvKey(normApp, convID)

	s.mu.Lock()
	defer s.mu.Unlock()

	gm, ok := s.groups[ck]
	if !ok {
		gm = &domain.GroupMeta{
			AppID:         normApp,
			GroupID:       groupID,
			ConvID:        convID,
			Members:       make(map[uint64]int64),
			MemberEpochs:  make(map[uint64]uint64),
			DiffusionMode: domain.DiffusionWrite,
		}
		s.groups[ck] = gm
	}
	gm.MemberVersion++
	ep := s.nextMemberEpochLocked(ck, uid)
	gm.Members[uid] = joinSeq
	gm.MemberEpochs[uid] = ep

	uk := domain.NewUserKey(normApp, uid)
	m := s.ensureUserMapLocked(uk)
	prev := m[convID]
	m[convID] = domain.UserConvState{
		AppID:             normApp,
		UserID:            uid,
		ConvID:            convID,
		ConvType:          domain.ConvTypeGroup,
		MemberStatus:      domain.MemberStatusActive,
		MembershipVersion: ep,
		MinSeq:            joinSeq,
		MaxSeq:            0,
		HasReadSeq:        joinSeq,
		SummarySeq:        joinSeq,
		Pinned:            prev.Pinned,
		Muted:             prev.Muted,
	}
	return gm.MemberVersion, nil
}

// RemoveGroupMember 将成员标为已退群、把 max_seq 封顶为 leaveSeq 并递增代数；
// frozen 快照用于纯读扩散大群退群时冻结最新消息预览。
func (s *ConvStore) RemoveGroupMember(_ context.Context, appID, groupID string, uid uint64, leaveSeq int64, frozen ...domain.ConvBriefSnapshot) (uint64, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.GroupConvID(groupID)
	ck := domain.NewConvKey(normApp, convID)

	s.mu.Lock()
	defer s.mu.Unlock()

	gm, ok := s.groups[ck]
	if !ok {
		return 0, errors.New("group not found")
	}
	gm.MemberVersion++
	delete(gm.Members, uid)
	delete(gm.MemberEpochs, uid)

	ep := s.nextMemberEpochLocked(ck, uid)
	uk := domain.NewUserKey(normApp, uid)
	m := s.ensureUserMapLocked(uk)
	st := m[convID]
	st.AppID = normApp
	st.UserID = uid
	st.ConvID = convID
	st.ConvType = domain.ConvTypeGroup
	st.MemberStatus = domain.MemberStatusLeft
	st.MembershipVersion = ep
	st.MaxSeq = leaveSeq
	if len(frozen) > 0 && (frozen[0].LastMsgBrief != "" || frozen[0].LastMsgSeq > 0) {
		st.LastMsgSeq = frozen[0].LastMsgSeq
		st.LastMsgBrief = frozen[0].LastMsgBrief
		st.LastMsgTimeMs = frozen[0].LastMsgTimeMs
	}
	m[convID] = st
	return gm.MemberVersion, nil
}

// UpgradeGroupDiffusionMode 单向把群升级为纯读扩散，人数下降不自动回退；
// 由大群治理流程调用。
func (s *ConvStore) UpgradeGroupDiffusionMode(_ context.Context, appID, convID string, switchSeq int64) (domain.DiffusionMode, error) {
	ck := domain.NewConvKey(appID, convID)
	s.mu.Lock()
	defer s.mu.Unlock()
	gm, ok := s.groups[ck]
	if !ok {
		return 0, errors.New("group not found")
	}
	if gm.DiffusionMode != domain.DiffusionRead {
		gm.DiffusionMode = domain.DiffusionRead
		gm.ModeSwitchSeq = switchSeq
	}
	return gm.DiffusionMode, nil
}

func (s *ConvStore) GetGroupSendAccess(_ context.Context, appID, convID string, userID uint64) (domain.GroupSendAccess, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gm, ok := s.groups[domain.NewConvKey(appID, convID)]
	if !ok {
		return domain.GroupSendAccess{}, false, nil
	}
	_, member := gm.Members[userID]
	return domain.GroupSendAccess{AppID: gm.AppID, MutedAll: gm.MutedAll, IsMember: member}, true, nil
}

func (s *ConvStore) GetGroupHeader(_ context.Context, appID, convID string, threshold int) (domain.GroupHeader, bool, error) {
	ck := domain.NewConvKey(appID, convID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	gm, ok := s.groups[ck]
	if !ok {
		return domain.GroupHeader{}, false, nil
	}
	mode := gm.DiffusionMode
	if mode == 0 {
		mode = domain.DiffusionWrite
	}
	return domain.GroupHeader{
		AppID:            gm.AppID,
		GroupID:          gm.GroupID,
		ConvID:           gm.ConvID,
		MemberVersion:    gm.MemberVersion,
		NeedsReadUpgrade: threshold > 0 && mode != domain.DiffusionRead && len(gm.Members) > threshold,
		MutedAll:         gm.MutedAll,
		DiffusionMode:    mode,
		ModeSwitchSeq:    gm.ModeSwitchSeq,
	}, true, nil
}

// GetGroupMember 返回单个成员的入群水位与成员代数；由权限校验与摘要投影调用。
func (s *ConvStore) GetGroupMember(_ context.Context, appID, convID string, userID uint64) (domain.GroupMemberInfo, bool, error) {
	ck := domain.NewConvKey(appID, convID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	gm, ok := s.groups[ck]
	if !ok {
		return domain.GroupMemberInfo{}, false, nil
	}
	minSeq, isMember := gm.Members[userID]
	if !isMember {
		return domain.GroupMemberInfo{}, false, nil
	}
	return domain.GroupMemberInfo{
		UserID:            userID,
		JoinMinSeq:        minSeq,
		MembershipVersion: gm.MemberEpochs[userID],
	}, true, nil
}

// GetGroupMeta 返回群元数据深拷贝；防止调用方改动内部 map 破坏并发安全。
func (s *ConvStore) GetGroupMeta(_ context.Context, appID, convID string) (domain.GroupMeta, bool, error) {
	ck := domain.NewConvKey(appID, convID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	gm, ok := s.groups[ck]
	if !ok {
		return domain.GroupMeta{}, false, nil
	}
	return cloneGroupMeta(gm), true, nil
}

// GetUserConvState 读取用户会话状态；返回 map 中的值拷贝。
func (s *ConvStore) GetUserConvState(_ context.Context, appID string, userID uint64, convID string) (domain.UserConvState, bool, error) {
	uk := domain.NewUserKey(appID, userID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.userConvs[uk]
	st, ok := m[convID]
	return st, ok, nil
}

// ApplyConvSummary 执行成员级 CAS 幂等条件摘要投影：
// 严格核验 AppID + UserID + ConvID + MembershipVersion + 成员有效区间 + SummarySeq 前置进度，绝不覆盖权限字段！
// ApplyConvSummary 执行成员级 CAS 摘要投影：核验成员代数、可见区间与前置 SummarySeq，
// 绝不覆盖 member_status / membership_version / min_seq / max_seq 等权限字段；
// 由 Transfer 摘要投影调用，保证宕机重放不双计 @。
func (s *ConvStore) ApplyConvSummary(_ context.Context, mut domain.ConvSummaryMutation) (bool, error) {
	normApp := domain.NormalizeAppID(mut.AppID)
	uk := domain.NewUserKey(normApp, mut.UserID)

	s.mu.Lock()
	defer s.mu.Unlock()

	m := s.ensureUserMapLocked(uk)
	st, exists := m[mut.ConvID]
	if !exists {
		if mut.ConvType == domain.ConvTypePrivate {
			st = domain.UserConvState{
				AppID:             normApp,
				UserID:            mut.UserID,
				ConvID:            mut.ConvID,
				ConvType:          domain.ConvTypePrivate,
				MemberStatus:      domain.MemberStatusActive,
				MembershipVersion: 1,
			}
		} else {
			// 群聊成员行仅由成员权限模块创建，摘要模块绝不凭空创建群权限行
			return false, nil
		}
	}

	// 1. 核验成员代数（拦截“退群再重新入群”前的迟到旧摘要任务）
	if mut.MembershipVersion > 0 && st.MembershipVersion > 0 && st.MembershipVersion != mut.MembershipVersion {
		return false, nil
	}
	// 2. 核验可见下界与退群截断上界（严防污染已退群成员状态）
	if mut.TargetSummarySeq < st.MinSeq {
		return false, nil
	}
	if st.MemberStatus == domain.MemberStatusLeft || st.MaxSeq < 0 || (st.MaxSeq > 0 && mut.TargetSummarySeq > st.MaxSeq) {
		if st.MemberStatus == domain.MemberStatusLeft && mut.TargetSummarySeq > st.MaxSeq {
			return false, nil
		}
		if st.MaxSeq < 0 || (st.MaxSeq > 0 && mut.TargetSummarySeq > st.MaxSeq) {
			return false, nil
		}
	}
	// 3. 核验成员级幂等进度 SummarySeq（部分成员写完宕机重放时，已推进过的成员直接跳过，绝不双计 @！）
	if mut.TargetSummarySeq <= st.SummarySeq || st.SummarySeq != mut.FromSummarySeq {
		return false, nil
	}

	st.SummarySeq = mut.TargetSummarySeq
	if mut.LastMsgSeq >= st.LastMsgSeq && mut.LastMsgSeq > 0 {
		st.LastMsgSeq = mut.LastMsgSeq
		st.LastMsgBrief = mut.LastMsgBrief
		st.LastMsgTimeMs = mut.LastMsgTimeMs
	}
	if mut.MentionDelta > 0 {
		st.UnreadAtCount += mut.MentionDelta
	}
	if mut.AdvanceSenderRead > st.HasReadSeq {
		st.HasReadSeq = mut.AdvanceSenderRead
	}
	m[mut.ConvID] = st
	return true, nil
}

// ListUserConvsPage 按 conv_id 字典序游标分页；内存版无持久化游标，
// 每次全量过滤后排序再截断，仅用于单测。
func (s *ConvStore) ListUserConvsPage(_ context.Context, appID string, userID uint64, afterConvID string, limit int) ([]domain.UserConvState, error) {
	uk := domain.NewUserKey(appID, userID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows := s.userConvs[uk]
	out := make([]domain.UserConvState, 0, len(rows))
	for convID, st := range rows {
		if convID > afterConvID {
			out = append(out, st)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ConvID < out[j].ConvID })
	return out[:min(len(out), limit)], nil
}

// UpdateHasReadSeq 单调推进已读水位并清零 @ 计数，同步清理稀疏 @ 索引中已被覆盖的 seq；
// membershipVersion 非 0 时强校验代数，防止跨退群/重入群误推进。
func (s *ConvStore) UpdateHasReadSeq(_ context.Context, appID string, userID uint64, convID string, membershipVersion uint64, readSeq int64) (domain.UserConvState, error) {
	normApp := domain.NormalizeAppID(appID)
	uk := domain.NewUserKey(normApp, userID)
	s.mu.Lock()
	defer s.mu.Unlock()

	m := s.ensureUserMapLocked(uk)
	st, exists := m[convID]
	if membershipVersion != 0 && (!exists || st.MembershipVersion != membershipVersion) {
		return domain.UserConvState{}, domain.ErrMembershipChanged
	}
	if !exists {
		st.AppID = normApp
		st.UserID = userID
		st.ConvID = convID
		st.MemberStatus = domain.MemberStatusActive
		st.MembershipVersion = 1
		if strings.HasPrefix(convID, "p:") {
			st.ConvType = domain.ConvTypePrivate
		} else if strings.HasPrefix(convID, "g:") {
			st.ConvType = domain.ConvTypeGroup
		}
	}
	if readSeq >= st.HasReadSeq {
		st.HasReadSeq = readSeq
		st.UnreadAtCount = 0
	}
	m[convID] = st

	// 同步清理大群稀疏 @ 索引中 <= readSeq 的条目
	if um, ok := s.mentions[uk]; ok {
		if cm, ok2 := um[convID]; ok2 {
			for seq := range cm {
				if seq <= st.HasReadSeq {
					delete(cm, seq)
				}
			}
		}
	}
	return st, nil
}

// RecordMentions 把 @ 提及写入稀疏索引 set，天然幂等；
// 供纯读扩散大群统计未读 @，由上行消息链路调用。
func (s *ConvStore) RecordMentions(_ context.Context, appID, convID string, seq int64, userIDs []uint64) error {
	if seq <= 0 || len(userIDs) == 0 {
		return nil
	}
	normApp := domain.NormalizeAppID(appID)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, uid := range userIDs {
		if uid == 0 {
			continue
		}
		uk := domain.NewUserKey(normApp, uid)
		um, ok := s.mentions[uk]
		if !ok {
			um = make(map[string]map[int64]struct{})
			s.mentions[uk] = um
		}
		cm, ok := um[convID]
		if !ok {
			cm = make(map[int64]struct{})
			um[convID] = cm
		}
		cm[seq] = struct{}{}
	}
	return nil
}

// CountUnreadMentions 统计 (afterSeq, untilSeq] 区间的未读 @ 条数；
// 左开右闭与 has_read_seq 语义对齐。
func (s *ConvStore) CountUnreadMentions(_ context.Context, appID string, userID uint64, convID string, afterSeq, untilSeq int64) (int32, error) {
	if untilSeq <= afterSeq {
		return 0, nil
	}
	uk := domain.NewUserKey(appID, userID)
	s.mu.RLock()
	defer s.mu.RUnlock()
	cm := s.mentions[uk][convID]
	var cnt int32
	for seq := range cm {
		if seq > afterSeq && seq <= untilSeq {
			cnt++
		}
	}
	return cnt, nil
}

// ensureUserMapLocked 取或懒建某用户的会话 map，调用方须持写锁。
func (s *ConvStore) ensureUserMapLocked(uk domain.UserKey) map[string]domain.UserConvState {
	m, ok := s.userConvs[uk]
	if !ok {
		m = make(map[string]domain.UserConvState)
		s.userConvs[uk] = m
	}
	return m
}

// cloneGroupMeta 深拷贝群元数据的两个 map 并补默认扩散模式，避免外部修改内部状态；
// 供 GetGroupMeta 与 CreateOrUpdateGroup 返回。
func cloneGroupMeta(gm *domain.GroupMeta) domain.GroupMeta {
	cp := *gm
	if cp.DiffusionMode == 0 {
		cp.DiffusionMode = domain.DiffusionWrite
	}
	cp.Members = make(map[uint64]int64, len(gm.Members))
	for k, v := range gm.Members {
		cp.Members[k] = v
	}
	cp.MemberEpochs = make(map[uint64]uint64, len(gm.MemberEpochs))
	for k, v := range gm.MemberEpochs {
		cp.MemberEpochs[k] = v
	}
	return cp
}
