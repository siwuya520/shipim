// Package login 是中台登录与长连接寻址服务，位于客户端接入链路入口。
// 职责边界：只回答「用户是谁」与「去哪连」，不持有连接与会话状态。
//   - /v1/login 对接渠道验票，经持久 AccountStore 把 (app_id, partner, pid) 原子映射为唯一 UserID，
//     并签发绑定权威 AppID 的 AccessToken；
//   - /v1/im/agent 验签令牌提取权威 AppID，调用内嵌 Navigator 挑选最优 Gateway，
//     分配 Worker/GameSvcID 并返回跨实例主备候选列表；令牌中的 AppID 是后续 State 鉴权的唯一权威租户来源。
package login

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/navigator"
)

// LoginReq 对接渠道验票与多租户账号登录请求。
type LoginReq struct {
	AppID    string `json:"app_id"`    // 业务租户标识（空时规范化为 default）
	Partner  string `json:"partner"`   // 渠道标识（如 visitor / wx_minigame / leiting）
	Pid      string `json:"pid"`       // 渠道侧唯一账号
	Ptoken   string `json:"ptoken"`    // 渠道短时签名票据（禁止为空）
	ServerID int32  `json:"server_id"` // 目标区服号（用于分配 GameSvcID）
}

// LoginResp 返回中台签发的确定性 UserID 与带租户绑定的 AccessToken。
type LoginResp struct {
	Code        int    `json:"code"`             // 业务状态码（0 表示成功，非 0 为错误码）
	Message     string `json:"message"`          // 状态说明或错误原因
	AppID       string `json:"app_id,omitempty"` // 签发令牌绑定的规范化租户标识
	UserID      uint64 `json:"user_id"`          // 中台持久分配的全局唯一用户 ID
	AccessToken string `json:"access_token"`     // 供后续长连接寻址与鉴权使用的访问令牌
}

// AgentReq 对应中台 POST /v1/im/agent 长连接寻址请求。
type AgentReq struct {
	AppID       string `json:"app_id"`        // 客户端声明的租户标识（仅作辅助校验，最终以令牌内权威 AppID 为准）
	UserID      uint64 `json:"user_id"`       // 登录获得的用户唯一 ID
	AccessToken string `json:"access_token"`  // 登录签发的访问令牌
	CommType    string `json:"comm_type"`     // 接入协议类型：tcp | ws（空默认 tcp）
	ServerID    int32  `json:"server_id"`     // 玩家区服（按区服决定 GameSvcID）
	PreferSvcID string `json:"prefer_svc_id"` // 12h 亲和复用提示
}

// AgentResp 兼容现网四字段并追加有序跨实例候选列表。
type AgentResp struct {
	Code         int                   `json:"code"`          // 业务状态码（0 表示成功，401 未鉴权，503 无可用网关）
	Message      string                `json:"message"`       // 状态说明或错误原因
	Server       string                `json:"server"`        // 首选网关公网地址（兼容现网字段）
	WorkerSvcID  string                `json:"worker_svc_id"` // 分配给用户的 Worker 服务标识
	GameSvcID    string                `json:"game_svc_id"`   // 按区服映射的 Game 服务标识
	BackupServer string                `json:"backup_server"` // 独立跨实例备选网关地址（无次选时为空）
	Candidates   []navigator.Candidate `json:"candidates"`    // 按优先级排序的候选网关列表
	TTLSeconds   uint32                `json:"ttl_seconds"`   // 候选列表在客户端的建议缓存有效秒数
}

// Service 实现中台 Login 进程（渠道验票 + 持久唯一账号映射 + 权威租户令牌签发 + 内嵌 Navigator 调度）。
type Service struct {
	demoLogin       bool                      // 是否显式开启开发/演示模式登录（允许跳过外部渠道验票）
	sched           *navigator.Scheduler      // 内嵌的长连接网关调度器
	auth            domain.TokenAuthenticator // 寻址接口使用的访问令牌鉴权器
	accounts        domain.AccountStore       // 渠道账号到 UserID 的唯一映射存储
	partnerVerifier domain.PartnerVerifier    // 外部渠道登录票据验真器
	tokenSecret     string                    // 生产级 HMAC-SHA256 访问令牌签发密钥（为空时退化为开发令牌）
	tokenTTL        time.Duration             // 签发访问令牌的有效期

	mu        sync.RWMutex     // 保护运行时可热更新的配置字段（accounts/partnerVerifier/demoLogin/tokenSecret/workers/gameBySrv）
	workers   []string         // 可分配的 Worker 服务实例标识列表
	gameBySrv map[int32]string // 区服号到 GameSvcID 的显式路由映射表
}

// New 创建内嵌 Navigator 调度器的中台 Login 服务（默认配备内存 AccountStore，生产可通过 SetAccountStore/SetPartnerVerifier 注入持久存储与 HMAC 渠道验票）。
func New(sched *navigator.Scheduler, auth domain.TokenAuthenticator, workers []string, gameBySrv map[int32]string) *Service {
	// 兜底初始化调度器、Worker 列表与默认区服映射
	if sched == nil {
		sched = navigator.NewScheduler()
	}
	if len(workers) == 0 {
		workers = []string{"worker-1"}
	}
	if gameBySrv == nil {
		gameBySrv = map[int32]string{1: "game-s1"}
	}
	s := &Service{
		sched:     sched,
		auth:      auth,
		accounts:  memory.NewAccountStore(),
		tokenTTL:  24 * time.Hour,
		workers:   workers,
		gameBySrv: gameBySrv,
	}
	// 若注入的鉴权器本身为 HMACTokenAuth，自动复用其共享密钥以保证签发与验签一致
	if hmacAuth, ok := auth.(*domain.HMACTokenAuth); ok && hmacAuth != nil && hmacAuth.Secret != "" {
		s.tokenSecret = hmacAuth.Secret
	}
	return s
}

// SetAccountStore 注入持久化账号映射存储（如 MySQL 唯一约束表），确保多副本与重启后同一渠道账号永远映射到同一 UserID。
func (s *Service) SetAccountStore(store domain.AccountStore) {
	if store == nil {
		return
	}
	s.mu.Lock()
	s.accounts = store
	s.mu.Unlock()
}

// SetPartnerVerifier 注入渠道票据签名验真器（如 HMACPartnerVerifier），严格校验签名、有效期及 (app_id, partner, pid) 归属。
func (s *Service) SetPartnerVerifier(verifier domain.PartnerVerifier) {
	s.mu.Lock()
	s.partnerVerifier = verifier
	s.mu.Unlock()
}

// EnableDemoLogin 显式开启本地开发/演示模式登录（允许在未配置渠道验票器与签发密钥时放行）。
func (s *Service) EnableDemoLogin() {
	s.mu.Lock()
	s.demoLogin = true
	s.mu.Unlock()
}

// SetTokenSigning 配置生产级 HMAC-SHA256 令牌签发密钥与有效期。
func (s *Service) SetTokenSigning(secret string, ttl time.Duration) {
	s.mu.Lock()
	s.tokenSecret = secret
	if ttl > 0 {
		s.tokenTTL = ttl
	}
	s.mu.Unlock()
}

// Scheduler 暴露内嵌调度器句柄。
func (s *Service) Scheduler() *navigator.Scheduler { return s.sched }

// HandleLogin 严格校验渠道票据、通过持久 AccountStore 原子解析唯一 UserID，并签发绑定权威 AppID 的 AccessToken。
func (s *Service) HandleLogin(ctx context.Context, req LoginReq) LoginResp {
	// 1. 清洗并校验登录必填参数
	partner := strings.TrimSpace(req.Partner)
	pid := strings.TrimSpace(req.Pid)
	ptoken := strings.TrimSpace(req.Ptoken)
	if partner == "" || pid == "" {
		return LoginResp{Code: 400, Message: "partner and pid are required"}
	}
	if ptoken == "" {
		return LoginResp{Code: 401, Message: "partner ticket (ptoken) is required"}
	}
	appID := domain.NormalizeAppID(req.AppID)

	// 2. 在读锁下快照当前登录依赖，避免持锁执行外部 IO
	s.mu.RLock()
	verifier := s.partnerVerifier
	demo := s.demoLogin
	accStore := s.accounts
	secret := s.tokenSecret
	ttl := s.tokenTTL
	s.mu.RUnlock()

	// 3. 生产安全护栏：未配置渠道验票器时，仅允许纯开发演示模式放行；一旦配置了签发密钥则强制要求验票器
	if verifier == nil && (!demo || secret != "") {
		return LoginResp{Code: 503, Message: "partner ticket verifier is required"}
	}
	if verifier != nil {
		if err := verifier.VerifyPartnerTicket(ctx, appID, partner, pid, ptoken); err != nil {
			return LoginResp{Code: 401, Message: err.Error()}
		}
	}

	// 4. 原子解析或创建 (appID, partner, pid) 对应的全局唯一 UserID
	uid, err := accStore.ResolveOrCreateUser(ctx, appID, partner, pid)
	if err != nil {
		return LoginResp{Code: 500, Message: err.Error()}
	}

	// 5. 签发访问令牌：开发/测试模式令牌同样嵌入权威 appID（tok:<app_id>:<uid>），杜绝跨租户复用令牌
	tok := fmt.Sprintf("tok:%s:%d", appID, uid)
	if secret != "" {
		signed, err := domain.SignAccessToken(secret, appID, uid, time.Now().Add(ttl))
		if err != nil {
			return LoginResp{Code: 500, Message: err.Error()}
		}
		tok = signed
	}

	return LoginResp{
		Code:        0,
		Message:     "ok",
		AppID:       appID,
		UserID:      uid,
		AccessToken: tok,
	}
}

// HandleAgent 实现中台 POST /v1/im/agent（强制以 Token 验签提取出的权威 AppID 进行网关调度，绝不盲信请求体 AppID）。
func (s *Service) HandleAgent(ctx context.Context, req AgentReq) AgentResp {
	// 1. 校验用户与令牌入参，并从令牌中提取受签名保护的权威 AppID
	if req.UserID == 0 || req.AccessToken == "" {
		return AgentResp{Code: 401, Message: "missing user_id or access_token"}
	}
	verifiedAppID, err := domain.AuthenticateAndResolveAppID(ctx, s.auth, req.AppID, req.UserID, req.AccessToken)
	if err != nil {
		return AgentResp{Code: 401, Message: err.Error()}
	}

	// 2. 默认接入协议为 tcp，调用内嵌调度器获取按权重与容灾排序的候选网关列表
	proto := req.CommType
	if proto == "" {
		proto = "tcp"
	}
	cands, ttl, err := s.sched.Dispatch(navigator.DispatchReq{
		AppID:       verifiedAppID,
		UserID:      req.UserID,
		Protocol:    proto,
		PreferSvcID: req.PreferSvcID,
	})
	if err != nil {
		if errors.Is(err, navigator.ErrNoAvailableGateway) {
			return AgentResp{Code: 503, Message: "NoIMAgent"}
		}
		return AgentResp{Code: 500, Message: err.Error()}
	}

	// 3. 按用户取模分配 Worker，按区服号解析目标 GameSvcID
	workerID := s.pickWorker(req.UserID)
	gameID := s.pickGame(req.ServerID)

	// 4. 组装响应：主地址取 cands[0]，若存在跨实例次选则填充 BackupServer
	backupAddr := ""
	if len(cands) > 1 {
		backupAddr = cands[1].Addr
	}
	return AgentResp{
		Code:         0,
		Message:      "ok",
		Server:       cands[0].Addr,
		WorkerSvcID:  workerID,
		GameSvcID:    gameID,
		BackupServer: backupAddr,
		Candidates:   cands,
		TTLSeconds:   ttl,
	}
}

// pickWorker 按用户 ID 稳定取模选择一个 Worker 实例标识。
func (s *Service) pickWorker(uid uint64) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.workers) == 0 {
		return "worker-1"
	}
	return s.workers[uid%uint64(len(s.workers))]
}

// pickGame 根据区服号查找显式配置的 GameSvcID，未命中时按默认命名规则生成。
func (s *Service) pickGame(serverID int32) string {
	if serverID <= 0 {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if gid, ok := s.gameBySrv[serverID]; ok {
		return gid
	}
	return fmt.Sprintf("game-s%d", serverID)
}

// HTTPHandler 暴露中台登录与寻址路由。
func (s *Service) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	// 渠道登录换取 UserID 与 AccessToken
	mux.HandleFunc("/v1/login", func(w http.ResponseWriter, r *http.Request) {
		var req LoginReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := s.HandleLogin(r.Context(), req)
		w.Header().Set("Content-Type", "application/json")
		// 将业务错误码映射为对应的 HTTP 状态码
		if resp.Code == 401 {
			w.WriteHeader(http.StatusUnauthorized)
		} else if resp.Code == http.StatusServiceUnavailable {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else if resp.Code != 0 {
			w.WriteHeader(http.StatusBadRequest)
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	// 鉴权并分配长连接接入网关、Worker 与 GameSvcID（限定 2s 超时保护）
	mux.HandleFunc("/v1/im/agent", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var req AgentReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := s.HandleAgent(ctx, req)
		w.Header().Set("Content-Type", "application/json")
		if resp.Code == 401 {
			w.WriteHeader(http.StatusUnauthorized)
		} else if resp.Code == 503 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	// 透传底层 Navigator 纯网关调度接口
	mux.Handle("/v1/im/dispatch", s.sched.HTTPHandler())
	return mux
}
