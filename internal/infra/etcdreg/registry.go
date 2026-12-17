// etcdreg 包是基础设施层的服务注册与发现适配器，统一负责 Gateway 节点与 State/Worker 内部 RPC
// 端点在 etcd 中的租约注册、保活与故障恢复，以及基于“先全量 List 再增量 Watch”的可靠节点发现。
// 被四个进程入口与 Navigator 调度器调用，屏蔽 etcd 客户端细节。
package etcdreg

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/navigator"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	DefaultPrefix  = "/shipim/gateways/" // 默认的网关节点注册根前缀
	ServicesPrefix = "/shipim/services/" // 内部 RPC 服务端点注册根前缀
)

// Registry 封装 etcd 租约服务注册（Gateway / State / Worker 统一使用）与实时 Watch 发现。
type Registry struct {
	cli    *clientv3.Client // 底层 etcd v3 客户端连接
	prefix string           // 网关节点注册根前缀（保证以 "/" 结尾）
}

// NewRegistry 创建并连接 etcd 注册中心客户端，自动规范化前缀末尾斜杠。
func NewRegistry(endpoints []string, prefix string) (*Registry, error) {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	return &Registry{cli: cli, prefix: prefix}, nil
}

// Close 关闭底层 etcd 客户端连接。
func (r *Registry) Close() error {
	return r.cli.Close()
}

// nodeKey 拼接网关节点在 etcd 中的完整键路径："<prefix><appID>/<svcID>/<proto>"。
func (r *Registry) nodeKey(appID, svcID, proto string) string {
	if appID == "" {
		appID = "default"
	}
	if proto == "" {
		proto = "tcp"
	}
	return fmt.Sprintf("%s%s/%s/%s", r.prefix, appID, svcID, proto)
}

// serviceEndpointKey 拼接内部 RPC 服务端点在 etcd 中的完整键路径："/shipim/services/<role>/<svcID>"。
func (r *Registry) serviceEndpointKey(role, svcID string) string {
	return fmt.Sprintf("%s%s/%s", ServicesPrefix, role, svcID)
}

// RegisterGateway 以租约方式注册网关节点，并按 interval 周期上报最新负载快照；返回停止注销函数。
func (r *Registry) RegisterGateway(ctx context.Context, gw *gateway.Gateway, leaseTTLSeconds int64, interval time.Duration) (func(), error) {
	if interval <= 0 {
		interval = time.Second
	}
	snap := gw.SnapshotNode()
	return r.register(ctx, r.nodeKey(snap.AppID, snap.SvcID, snap.Protocol), leaseTTLSeconds, interval,
		func() ([]byte, error) { return json.Marshal(gw.SnapshotNode()) })
}

// RegisterServiceEndpoint 发布内部 RPC 服务端点到 etcd，并在租约意外丢失后自动重建租约恢复注册；返回停止注销函数。
func (r *Registry) RegisterServiceEndpoint(ctx context.Context, ep domain.ServiceEndpoint, leaseTTLSeconds int64) (func(), error) {
	return r.register(ctx, r.serviceEndpointKey(ep.Role, ep.SvcID), leaseTTLSeconds, 0, func() ([]byte, error) {
		ep.ReportedAt = time.Now()
		return json.Marshal(ep)
	})
}

// register 是通用的 etcd 租约注册与自动恢复核心流程：
//  1. 首次通过 CreateRevision(key)==0 原子事务独占抢占键，防止同 ID 节点双活覆盖；
//  2. 启动后台协程维持 KeepAlive 心跳，并按需周期性通过 LeaseValue(key)==id 事务刷新动态负载值；
//  3. 一旦 KeepAlive 通道关闭或返回 TTL<=0（网络分区/etcd 重启导致租约失效），立即撤销旧租约并退避重试重新抢占，直至恢复或上下文取消。
func (r *Registry) register(parent context.Context, key string, ttl int64, interval time.Duration, value func() ([]byte, error)) (func(), error) {
	if ttl <= 0 {
		ttl = 10
	}
	ctx, cancel := context.WithCancel(parent)
	// 限时主动撤销指定租约，加速下线节点摘除
	revoke := func(id clientv3.LeaseID) {
		reqCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_, _ = r.cli.Revoke(reqCtx, id)
	}
	// 带所有权条件（owner）的事务写入：保证仅当键空闲或仍归本租约所有时才允许覆盖
	publish := func(ctx context.Context, id clientv3.LeaseID, owner clientv3.Cmp) error {
		raw, err := value()
		if err != nil {
			return err
		}
		resp, err := r.cli.Txn(ctx).If(owner).Then(clientv3.OpPut(key, string(raw), clientv3.WithLease(id))).Commit()
		if err != nil {
			return err
		}
		if !resp.Succeeded {
			return fmt.Errorf("registration %s is owned by another lease", key)
		}
		return nil
	}
	// 申请新租约 -> 原子独占写入键 -> 开启 KeepAlive 保活流；任一步失败均回滚撤销租约
	establish := func() (clientv3.LeaseID, <-chan *clientv3.LeaseKeepAliveResponse, error) {
		reqCtx, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		lease, err := r.cli.Grant(reqCtx, ttl)
		if err != nil {
			return 0, nil, err
		}
		// 仅当 key 当前不存在（CreateRevision == 0）时才允许抢占注册
		if err := publish(reqCtx, lease.ID, clientv3.Compare(clientv3.CreateRevision(key), "=", 0)); err != nil {
			revoke(lease.ID)
			return 0, nil, err
		}
		keepAlive, err := r.cli.KeepAlive(ctx, lease.ID)
		if err != nil {
			revoke(lease.ID)
			return 0, nil, err
		}
		return lease.ID, keepAlive, nil
	}
	// 同步完成首次注册，确保调用方返回前节点已在 etcd 可见
	id, alive, err := establish()
	if err != nil {
		cancel()
		return nil, err
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var refresh <-chan time.Time
		if interval > 0 {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			refresh = ticker.C
		}
		for {
			select {
			case <-ctx.Done():
				// 主动注销：撤销当前租约并退出守护协程
				revoke(id)
				return
			case <-refresh:
				// 周期刷新节点元数据（如连接数/负载），校验 LeaseValue 防止覆写其他实例的新租约
				reqCtx, stop := context.WithTimeout(ctx, 2*time.Second)
				err := publish(reqCtx, id, clientv3.Compare(clientv3.LeaseValue(key), "=", id))
				stop()
				if err != nil && ctx.Err() == nil {
					log.Printf("etcd: refresh %s: %v", key, err)
				}
			case response, ok := <-alive:
				// 正常收到保活响应且剩余 TTL 有效，继续维持租约
				if ok && response != nil && response.TTL > 0 {
					continue
				}
				// KeepAlive 流中断或租约已过期：先清理残留租约，再按固定间隔重试重建租约与注册
				revoke(id)
				id = 0
				for retryRegistry(ctx) {
					id, alive, err = establish()
					if err == nil {
						break
					}
					if ctx.Err() == nil {
						log.Printf("etcd: restore %s: %v", key, err)
					}
				}
				// 上下文已取消导致未能恢复，直接退出
				if id == 0 {
					return
				}
			}
		}
	}()
	return func() { cancel(); <-done }, nil
}

// WatchServiceEndpoints 监听指定角色（role）的内部服务端点变更，在 Watch 发生终态错误（含历史修订版本被压缩）后自动全量重读快照并触发差量回调。
func (r *Registry) WatchServiceEndpoints(ctx context.Context, role string, onPut func(domain.ServiceEndpoint), onDelete func(svcID string)) (func(), error) {
	prefix := fmt.Sprintf("%s%s/", ServicesPrefix, role)
	return r.watchPrefix(ctx, prefix,
		func(_ string, raw []byte) {
			var ep domain.ServiceEndpoint
			if json.Unmarshal(raw, &ep) == nil && ep.SvcID != "" && onPut != nil {
				onPut(ep)
			}
		},
		func(key string) {
			if id := strings.TrimPrefix(key, prefix); id != "" && onDelete != nil {
				onDelete(id)
			}
		})
}

// WatchGateways 监听所有网关节点变更并直接同步至导航调度器（Scheduler）。
func (r *Registry) WatchGateways(ctx context.Context, sched *navigator.Scheduler) (func(), error) {
	return r.WatchGatewayNodes(ctx,
		func(n domain.GatewayNode) { sched.ReportNode(n) },
		func(svcID, proto string) { sched.RemoveNode(svcID, proto) },
	)
}

// WatchGatewayNodes 监听网关根前缀下的节点上下线与负载更新，通过回调函数通知上层。
func (r *Registry) WatchGatewayNodes(ctx context.Context, onPut func(domain.GatewayNode), onDelete func(svcID, proto string)) (func(), error) {
	return r.watchPrefix(ctx, r.prefix,
		func(_ string, raw []byte) {
			var node domain.GatewayNode
			if json.Unmarshal(raw, &node) == nil && node.SvcID != "" && onPut != nil {
				onPut(node)
			}
		},
		func(key string) {
			if id, proto := r.parseKey(key); id != "" && onDelete != nil {
				onDelete(id, proto)
			}
		})
}

// watchPrefix 实现基于前缀的“先全量 List + 再从 Revision+1 增量 Watch + 断流/压缩后全量重读对账”的可靠发现闭环。
func (r *Registry) watchPrefix(parent context.Context, prefix string, onPut func(string, []byte), onDelete func(string)) (func(), error) {
	ctx, cancel := context.WithCancel(parent)
	// 限时全量拉取当前前缀下的所有键值对快照
	list := func() (*clientv3.GetResponse, error) {
		reqCtx, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		return r.cli.Get(reqCtx, prefix, clientv3.WithPrefix())
	}
	// 同步完成首次全量拉取，确保 Watch 启动前上层已拿到初始视图
	current, err := list()
	if err != nil {
		cancel()
		return nil, err
	}

	// known 记录本地已回调过的 key -> ModRevision，用于重读快照时精准计算差量
	known := make(map[string]int64)
	replaceSnapshot := func(resp *clientv3.GetResponse) {
		next := make(map[string]int64, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			next[string(kv.Key)] = kv.ModRevision
		}
		// 1. 先通知已从新快照中消失的键，避免陈旧节点残留
		for key := range known {
			if _, exists := next[key]; !exists {
				onDelete(key)
			}
		}
		// 2. 再仅对新增或 ModRevision 发生变化的键回调 onPut，减少无效刷新
		for _, kv := range resp.Kvs {
			if known[string(kv.Key)] != kv.ModRevision {
				onPut(string(kv.Key), kv.Value)
			}
		}
		known = next
	}
	replaceSnapshot(current)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			watchCtx, cancelWatch := context.WithCancel(ctx)
			// 从当前快照 Revision+1 开始增量监听，保证全量与增量之间无缝衔接、不漏事件
			for response := range r.cli.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(current.Header.Revision+1)) {
				if err := response.Err(); err != nil {
					// 遇到修订版本压缩（ErrCompacted）或连接终态错误时，跳出当前 Watch 循环触发全量重读
					if ctx.Err() == nil {
						log.Printf("etcd: refresh watch %s: %v", prefix, err)
					}
					break
				}
				for _, event := range response.Events {
					key := string(event.Kv.Key)
					if event.Type == clientv3.EventTypeDelete {
						delete(known, key)
						onDelete(key)
					} else {
						known[key] = event.Kv.ModRevision
						onPut(key, event.Kv.Value)
					}
				}
			}
			cancelWatch()
			// Watch 通道异常关闭或压缩中断：置空快照并退避重试全量 List，与本地 known 对账后基于新 Revision 重建 Watch
			current = nil
			for retryRegistry(ctx) {
				if updated, err := list(); err == nil {
					current = updated
					replaceSnapshot(updated)
					break
				} else if ctx.Err() == nil {
					log.Printf("etcd: reload %s: %v", prefix, err)
				}
			}
			if current == nil {
				return
			}
		}
	}()
	return func() { cancel(); <-done }, nil
}

// retryRegistry 在重试前等待 1 秒；若上下文已取消则立即返回 false 终止重试循环。
func retryRegistry(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// parseKey 从完整的网关节点键路径中解析出服务实例 ID（svcID）与接入协议（proto，默认 tcp）。
func (r *Registry) parseKey(fullKey string) (svcID, proto string) {
	trimmed := strings.TrimPrefix(fullKey, r.prefix)
	parts := strings.Split(trimmed, "/")
	if len(parts) >= 3 {
		return parts[1], parts[2]
	}
	if len(parts) == 2 {
		return parts[1], "tcp"
	}
	return "", "tcp"
}
