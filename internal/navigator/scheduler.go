// Package navigator 是长连接网关调度器，按负载、带宽与故障域为客户端挑选最优 Gateway。
// 职责边界：只做「选哪个节点」的决策，不持有连接、不验签、不转发业务数据。
// 输入为网关上报的 ConnNum/MaxConn、EgressBps/SafeEgressBudget、Zone、Backup、Draining；
// 输出为按优先级排序的候选接入点。
// 实现上用 Copy-on-Write 不可变快照让寻址路径零锁，用滑动窗口平滑带宽尖峰，
// 并以主备池隔离、跨 SvcID/Zone 真主备及亲和复用降低故障切换抖动。
package navigator

import (
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

const (
	defaultWindowSize   = 5                // 下行速率滑动平滑窗口长度（5 个采样点）
	defaultStaleTimeout = 10 * time.Second // 节点心跳失联摘除超时
	defaultCandidateTTL = 30               // 下发给客户端的候选列表有效秒数
)

var (
	// ErrNoAvailableGateway 表示过滤掉摘流、超时、满载及协议不匹配节点后无健康网关可供分配。
	ErrNoAvailableGateway = errors.New("navigator: 当前无可用健康网关节点")
)

// Candidate 是下发给客户端的单个已排序候选网关接入点。
type Candidate struct {
	SvcID    string  `json:"svc_id"`   // 网关实例唯一标识（用于区分跨实例真主备）
	Addr     string  `json:"addr"`     // 公网 TCP/WS 地址
	Protocol string  `json:"protocol"` // tcp | ws
	Zone     string  `json:"zone"`     // 机房/机架故障域
	Score    float64 `json:"score"`    // 当前计算权重（便于排障与可观测性）
}

// DispatchReq 对应 HTTP /v1/im/dispatch 网关寻址请求。
type DispatchReq struct {
	AppID       string `json:"app_id"`        // 请求归属租户标识（空时不限租户）
	UserID      uint64 `json:"user_id"`       // 请求寻址的用户 ID
	Protocol    string `json:"protocol"`      // 期望接入协议：tcp | ws
	PreferSvcID string `json:"prefer_svc_id"` // 12h 亲和复用提示（短时断线优先回连原健康节点）
}

// DispatchResp 返回按优先级排列的跨实例候选网关列表与 TTL。
type DispatchResp struct {
	Code       int         `json:"code"`        // 业务状态码（0 表示成功，503 表示无可用网关）
	Message    string      `json:"message"`     // 状态说明或错误信息
	Candidates []Candidate `json:"candidates"`  // 有序候选网关列表（最多 2 个，主备异实例）
	TTLSeconds uint32      `json:"ttl_seconds"` // 客户端缓存该候选列表的有效秒数
}

// slidingWindow 为固定容量环形滑动窗口，用于平滑 1s 瞬时下行带宽尖峰噪声。
type slidingWindow struct {
	samples []int64 // 固定长度的环形采样缓冲区
	idx     int     // 下一次写入的环形槽位游标
	count   int     // 当前已填充的有效样本数（最大等于 len(samples)）
	sum     int64   // 窗口内所有有效样本的累加和，用于 O(1) 计算均值
}

// newSlidingWindow 创建指定容量的环形滑动窗口。
func newSlidingWindow(size int) *slidingWindow {
	return &slidingWindow{samples: make([]int64, size)}
}

// Add 向环形滑动窗口追加一个采样点，并在 O(1) 时间内维护窗口总和。
func (w *slidingWindow) Add(val int64) {
	if w.count < len(w.samples) {
		// 窗口未满：直接写入并累加有效样本计数
		w.samples[w.idx] = val
		w.sum += val
		w.count++
	} else {
		// 窗口已满：O(1) 减去即将被覆盖的旧样本，加上新样本
		w.sum -= w.samples[w.idx]
		w.samples[w.idx] = val
		w.sum += val
	}
	w.idx = (w.idx + 1) % len(w.samples)
}

// Avg 按实际已采样数 count 求均值，修复了 Plato 原版冷启动未满 5 个样本仍强行除以 5 的偏差。
func (w *slidingWindow) Avg() float64 {
	if w.count == 0 {
		return 0
	}
	return float64(w.sum) / float64(w.count)
}

// nodeRecord 保存单个网关节点的最新上报信息及其下行带宽滑动窗口（仅写路径在锁内访问）。
type nodeRecord struct {
	node         domain.GatewayNode // 节点最新上报的元数据与负载指标
	egressWindow *slidingWindow     // 节点出口下行速率平滑窗口
}

// snapshot 是 Copy-on-Write 不可变只读快照，供在线 Dispatch 请求完全无锁并发读取。
type snapshot struct {
	nodes []scoredNode // 按融合权重降序预排序的只读节点切片
}

// scoredNode 表示已预计算完平滑带宽与融合权重的快照节点条目。
type scoredNode struct {
	node           domain.GatewayNode // 节点上报快照
	smoothEgress   float64            // 滑动窗口平滑后的下行速率（Bps）
	weight         float64            // 融合剩余连接数与带宽余量后的调度权重
	remainConn     int64              // 剩余可用连接数（MaxConn - ConnNum）
	bandwidthRatio float64            // 下行带宽余量折扣系数，范围 [0, 1]
}

// Scheduler 融合了 Plato IPConfig 与 GourmetShip Login V2 网关寻址设计：
//  1. Copy-on-Write 原子快照（atomic.Pointer）：在线寻址零锁竞争且无网络 IO（修复 Plato 并发写竞态）；
//  2. 5 采样滑动窗口平滑出口带宽，采用「剩余连接数 × clamp(1 - 平滑下行速率/安全预算, 0, 1)」动态调权；
//  3. 主备池隔离（主池非空优先主池，主池全满/故障自动切备池）+ 亲和复用；
//  4. 强制挑选不同 SvcID（优先不同 Zone 故障域）的独立次选，修复 GourmetShip 同实例假主备缺陷。
type Scheduler struct {
	mu           sync.Mutex               // 仅保护后台写路径（records 更新与快照重建）
	records      map[string]*nodeRecord   // 仅写路径持有锁：key = svcID + "|" + protocol
	snap         atomic.Pointer[snapshot] // Copy-on-Write 原子只读快照指针，读路径无锁读取
	staleTimeout time.Duration            // 节点心跳失联摘除超时阈值
	nowFn        func() time.Time         // 时钟函数（默认 time.Now，便于单测控时）
	rngMu        sync.Mutex               // 保护非并发安全的伪随机数生成器 rng
	rng          *rand.Rand               // 加权随机抽取使用的伪随机数生成器
}

// NewScheduler 创建 Navigator 长连接调度器。
func NewScheduler() *Scheduler {
	s := &Scheduler{
		records:      make(map[string]*nodeRecord),
		staleTimeout: defaultStaleTimeout,
		nowFn:        time.Now,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	// 初始化空快照，保证并发 Dispatch 永远读取到非 nil 指针
	s.snap.Store(&snapshot{})
	return s
}

// nodeKey 生成网关节点在 records 表中的复合唯一键（svcID|protocol）。
func nodeKey(svcID, proto string) string {
	return svcID + "|" + proto
}

// ReportNode 接收 etcd Watch / 网关周期上报的负载数据，更新滑动窗口并原子发布新快照。
func (s *Scheduler) ReportNode(n domain.GatewayNode) {
	if n.Protocol == "" {
		n.Protocol = "tcp"
	}
	if n.ReportedAt.IsZero() {
		n.ReportedAt = s.nowFn()
	}

	// 写路径加锁更新节点状态与滑动窗口，并重建不可变快照原子发布
	s.mu.Lock()
	k := nodeKey(n.SvcID, n.Protocol)
	rec, ok := s.records[k]
	if !ok {
		rec = &nodeRecord{egressWindow: newSlidingWindow(defaultWindowSize)}
		s.records[k] = rec
	}
	rec.node = n
	if n.EgressBps >= 0 {
		rec.egressWindow.Add(n.EgressBps)
	}
	s.rebuildSnapshotLocked()
	s.mu.Unlock()
}

// RemoveNode 在网关下线或 etcd 租约过期时立即摘除该节点并发布新快照。
func (s *Scheduler) RemoveNode(svcID, proto string) {
	if proto == "" {
		proto = "tcp"
	}
	s.mu.Lock()
	delete(s.records, nodeKey(svcID, proto))
	s.rebuildSnapshotLocked()
	s.mu.Unlock()
}

// rebuildSnapshotLocked 在后台写路径预计算每个节点的融合权重，生成全新的不可变快照替换旧指针。
func (s *Scheduler) rebuildSnapshotLocked() {
	list := make([]scoredNode, 0, len(s.records))
	for _, rec := range s.records {
		n := rec.node
		remain := n.MaxConn - n.ConnNum
		if n.MaxConn <= 0 {
			// 未配置最大容量时按未知容量兜底为权重 1，避免误判为 0 不可用
			remain = 1
		}
		if remain < 0 {
			remain = 0
		}
		smoothBps := rec.egressWindow.Avg()
		bwFactor := 1.0
		if n.SafeEgressBudget > 0 {
			// 下行带宽越逼近安全预算，折扣系数越趋近 0，自动将新连接导流向带宽空闲网关
			bwFactor = 1.0 - smoothBps/float64(n.SafeEgressBudget)
			if bwFactor < 0 {
				bwFactor = 0
			} else if bwFactor > 1 {
				bwFactor = 1
			}
		}
		weight := float64(remain) * bwFactor
		list = append(list, scoredNode{
			node:           n,
			smoothEgress:   smoothBps,
			weight:         weight,
			remainConn:     remain,
			bandwidthRatio: bwFactor,
		})
	}
	// 按权重降序排序，便于监控观测与确定性 tie-break
	sort.Slice(list, func(i, j int) bool {
		if list[i].weight != list[j].weight {
			return list[i].weight > list[j].weight
		}
		return list[i].node.SvcID < list[j].node.SvcID
	})
	// 原子替换不可变快照指针，在线 Dispatch 立即看到最新视图且无需加锁
	s.snap.Store(&snapshot{nodes: list})
}

// Dispatch 无锁读取不可变快照，按「过滤 → 主备选池 → 亲和复用 → 加权抽取 → 跨区挑独立备选」返回最多 2 个候选网关。
func (s *Scheduler) Dispatch(req DispatchReq) ([]Candidate, uint32, error) {
	if req.Protocol == "" {
		req.Protocol = "tcp"
	}
	// 无锁原子读取最新不可变快照
	snap := s.snap.Load()
	now := s.nowFn()

	// 第一步：过滤不匹配 App/协议、正在摘流、心跳过期或已达连接硬上限的节点，并拆分主备池
	var primaryPool, backupPool []scoredNode
	for _, sn := range snap.nodes {
		n := sn.node
		if req.AppID != "" && n.AppID != "" && n.AppID != req.AppID {
			continue
		}
		if n.Protocol != req.Protocol || n.Draining || n.Addr == "" {
			continue
		}
		if now.Sub(n.ReportedAt) > s.staleTimeout {
			continue
		}
		if n.MaxConn > 0 && n.ConnNum >= n.MaxConn {
			continue
		}
		if n.Backup {
			backupPool = append(backupPool, sn)
		} else {
			primaryPool = append(primaryPool, sn)
		}
	}

	// 第二步：有健康主池优先用主池，否则自动降级启用备池
	activePool := primaryPool
	if len(activePool) == 0 {
		activePool = backupPool
	}
	if len(activePool) == 0 {
		return nil, 0, ErrNoAvailableGateway
	}

	// 第三步：尝试亲和复用（短时闪断优先回连原健康节点，降低网关路由抖动）；否则按权重随机抽取
	var first scoredNode
	pickedAffinity := false
	if req.PreferSvcID != "" {
		for _, sn := range activePool {
			if sn.node.SvcID == req.PreferSvcID && sn.weight > 0 {
				first = sn
				pickedAffinity = true
				break
			}
		}
	}
	if !pickedAffinity {
		first = s.weightedPick(activePool)
	}

	res := []Candidate{toCandidate(first)}

	// 第四步：强制挑选不同 SvcID（且优先不同 Zone 故障域）的独立次选，实现真跨实例故障切换
	allEligible := append(append([]scoredNode(nil), primaryPool...), backupPool...)
	var diffZone, sameZone []scoredNode
	for _, sn := range allEligible {
		if sn.node.SvcID == first.node.SvcID {
			continue
		}
		if first.node.Zone != "" && sn.node.Zone != "" && sn.node.Zone != first.node.Zone {
			diffZone = append(diffZone, sn)
		} else {
			sameZone = append(sameZone, sn)
		}
	}
	if len(diffZone) > 0 {
		res = append(res, toCandidate(s.weightedPick(diffZone)))
	} else if len(sameZone) > 0 {
		res = append(res, toCandidate(s.weightedPick(sameZone)))
	}

	return res, defaultCandidateTTL, nil
}

// weightedPick 执行加权随机抽取（避免所有新连接瞬间涌向“固定第一名”引发羊群效应）。
func (s *Scheduler) weightedPick(pool []scoredNode) scoredNode {
	if len(pool) == 1 {
		return pool[0]
	}
	// 累加候选池总权重，零权重节点赋予极小兜底权重以支持软上限降级分配
	total := 0.0
	for _, sn := range pool {
		w := sn.weight
		if w <= 0 {
			w = 0.01 // 全部节点触及带宽软上限时，仍保留极小权重降级分配
		}
		total += w
	}
	// 在短临界区内生成 [0, total) 区间随机数
	s.rngMu.Lock()
	r := s.rng.Float64() * total
	s.rngMu.Unlock()

	// 轮盘赌扫描定位命中节点
	acc := 0.0
	for _, sn := range pool {
		w := sn.weight
		if w <= 0 {
			w = 0.01
		}
		acc += w
		if r <= acc {
			return sn
		}
	}
	return pool[len(pool)-1]
}

// toCandidate 将内部 scoredNode 转换为对外响应的 Candidate（Score 保留两位小数）。
func toCandidate(sn scoredNode) Candidate {
	return Candidate{
		SvcID:    sn.node.SvcID,
		Addr:     sn.node.Addr,
		Protocol: sn.node.Protocol,
		Zone:     sn.node.Zone,
		Score:    math.Round(sn.weight*100) / 100,
	}
}

// HTTPHandler 对外暴露 POST/GET /v1/im/dispatch 接口，供客户端建连或断线重连时寻址。
func (s *Scheduler) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/im/dispatch", func(w http.ResponseWriter, r *http.Request) {
		// 兼容 POST JSON 请求体与 GET 查询参数两种调用方式
		var req DispatchReq
		if r.Method == http.MethodPost {
			_ = json.NewDecoder(r.Body).Decode(&req)
		} else {
			req.AppID = r.URL.Query().Get("app_id")
			req.Protocol = r.URL.Query().Get("protocol")
			req.PreferSvcID = r.URL.Query().Get("prefer_svc_id")
		}
		cands, ttl, err := s.Dispatch(req)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(DispatchResp{Code: 503, Message: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(DispatchResp{
			Code:       0,
			Message:    "ok",
			Candidates: cands,
			TTLSeconds: ttl,
		})
	})
	return mux
}
