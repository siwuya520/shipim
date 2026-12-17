// 本文件是 State 进程（无状态会话控制面）的入口：会话状态全量托管于共享 Redis，
// 通过 gRPC 接收 Gateway 的鉴权、续租、帧透传与断连上报，并向 Gateway 反向下发踢人指令。
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/etcdreg"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/infra/redisstore"
	"github.com/shipim/shipim/internal/rpcx"
	"github.com/shipim/shipim/internal/state"
)

// 进程 3：无状态高可用 State 会话控制面（状态全量托管于共享 Redis Cluster 同槽位 Hash Tag，支持向 etcd 注册多副本）。
//
// 启动顺序（不可随意调换）：
//  1. 解析配置并校验生产密钥：尽早失败，避免监听后才暴露无鉴权服务；
//  2. 加载 RPC 传输配置并监听退出信号：先建立停机通道，保证后续失败可统一清理；
//  3. 连接 Redis 并构建 RouteStore：这是会话状态的唯一真相源，必须先于业务逻辑就绪；
//  4. 装配 Worker 路由与令牌验签器，创建 State 服务：依赖注入完成后才开始受理请求；
//  5. 初始化 Gateway 连接池并加载静态映射：踢旧连接与回推都依赖此通道；
//  6. 监听 gRPC 端口并确定通告地址：地址必须先确定才能注册到 etcd；
//  7. 启动 Watch 与自身端点注册：服务完全可用后再对集群可见；
//  8. 最后启动 gRPC 服务并等待信号；停机时先摘注册、停 Watch，再优雅关闭服务。
func main() {
	// 解析命令行启动参数
	svcID := flag.String("svc-id", "state-1", "unique State service ID")
	grpcAddr := flag.String("grpc", "127.0.0.1:9200", "internal gRPC listen address")
	advertiseGRPC := flag.String("advertise-grpc", "", "internal gRPC address registered to etcd (defaults to --grpc)")
	workerGRPC := flag.String("worker-grpc", "worker-1=127.0.0.1:9300", "optional IM Worker gRPC endpoints")
	gatewaysSpec := flag.String("gateways", "", "optional static gateways map: gw-1=127.0.0.1:9101,gw-2=127.0.0.1:9102")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis address for multi-device RouteStore")
	etcdEndpoints := flag.String("etcd", "127.0.0.1:2379", "comma-separated etcd endpoints (empty to disable)")
	etcdPrefix := flag.String("etcd-prefix", etcdreg.DefaultPrefix, "etcd gateway key prefix")
	tokenSecret := flag.String("token-secret", os.Getenv("SHIPIM_TOKEN_SECRET"), "HMAC-SHA256 secret for access token validation")
	hbTimeout := flag.Duration("hb-timeout", 45*time.Second, "heartbeat timeout")
	leaseTimeout := flag.Duration("lease-timeout", 10*time.Second, "reconnect grace lease")
	sessionLease := flag.Duration("session-lease", 30*time.Second, "gateway session lease TTL")
	dev := flag.Bool("dev", os.Getenv("SHIPIM_DEV_MODE") == "1", "enable local development defaults")
	flag.Parse()
	// 生产环境必须配置访问令牌验签密钥
	if !*dev && strings.TrimSpace(*tokenSecret) == "" {
		log.Fatal("[state] production requires an access-token secret")
	}

	// 加载内部 RPC 传输安全配置
	transport, err := rpcx.LoadTransport(*dev, "state")
	if err != nil {
		log.Fatalf("[state] configure internal RPC: %v", err)
	}

	// 监听系统终止信号，用于优雅停机
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 连接 Redis 并构建多端在线路由存储 RouteStore
	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("[state:%s] connect redis %s failed: %v", *svcID, *redisAddr, err)
	}
	defer rdb.Close()
	routes := redisstore.NewRouteStore(rdb)

	// 可选初始化 Worker 业务路由客户端（用于兼容经 State 转发的业务路径）
	var biz domain.BizRouter
	var workerRouter *rpcx.WorkerRouterClient
	if strings.TrimSpace(*workerGRPC) != "" {
		var err error
		workerRouter, err = rpcx.NewWorkerRouterClient(*workerGRPC, transport)
		if err != nil {
			log.Fatalf("[state:%s] init worker router %s failed: %v", *svcID, *workerGRPC, err)
		}
		defer workerRouter.Close()
		biz = workerRouter
	}

	// 初始化访问令牌验签器（未配置密钥时仅限开发模式内存降级）
	var auth domain.TokenAuthenticator
	if strings.TrimSpace(*tokenSecret) != "" {
		auth = domain.NewHMACTokenAuth(strings.TrimSpace(*tokenSecret))
	} else {
		log.Printf("[state:%s] WARNING: running with demo memory.TokenAuth; set --token-secret or SHIPIM_TOKEN_SECRET in production", *svcID)
		auth = &memory.TokenAuth{}
	}

	// 创建 State 核心控制面服务
	stateSvc := state.New(state.Config{
		HeartbeatTimeout: *hbTimeout,
		ReconnectLease:   *leaseTimeout,
		SessionLeaseTTL:  *sessionLease,
	}, auth, routes, biz)
	defer stateSvc.Stop()

	// 初始化 Gateway 连接池并加载静态 Gateway 地址映射（可选）
	gwPool := rpcx.NewGatewayPool(transport)
	defer gwPool.Close()
	if *gatewaysSpec != "" {
		if err := gwPool.UpsertMany(*gatewaysSpec); err != nil {
			log.Fatalf("[state:%s] init static gateways failed: %v", *svcID, err)
		}
		for _, g := range gwPool.AllGateways() {
			stateSvc.RegisterGateway(g)
		}
	}

	// 监听内部 gRPC 端口并确定对外通告地址
	ln, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("[state:%s] listen grpc %s failed: %v", *svcID, *grpcAddr, err)
	}
	advRPC := *advertiseGRPC
	if advRPC == "" {
		advRPC = ln.Addr().String()
	}

	// 若配置了 etcd，则订阅 Gateway/Worker 动态节点并注册自身 State 服务端点
	var stopGWWatch, stopWorkerWatch, stopStateReg func()
	if strings.TrimSpace(*etcdEndpoints) != "" {
		reg, err := etcdreg.NewRegistry(splitCSV(*etcdEndpoints), *etcdPrefix)
		if err != nil {
			log.Fatalf("[state:%s] connect etcd failed: %v", *svcID, err)
		}
		defer reg.Close()

		// 监听 Gateway 上下线，动态维护用于踢人与回推的 Gateway 客户端池
		stopGWWatch, err = reg.WatchGatewayNodes(ctx,
			func(n domain.GatewayNode) {
				if n.RPCAddr != "" {
					if cli, err := gwPool.Upsert(n.SvcID, n.RPCAddr); err == nil && cli != nil {
						stateSvc.RegisterGateway(cli)
					}
				}
			},
			func(id, _ string) {
				gwPool.Remove(id)
				stateSvc.UnregisterGateway(id)
			},
		)
		if err != nil {
			log.Fatalf("[state:%s] etcd watch gateways failed: %v", *svcID, err)
		}

		// 若启用了 Worker 路由，则监听 Worker 节点动态变更
		if workerRouter != nil {
			stopWorkerWatch, _ = reg.WatchServiceEndpoints(ctx, "worker",
				func(ep domain.ServiceEndpoint) { _ = workerRouter.Upsert(ep.SvcID, ep.RPCAddr) },
				func(id string) { workerRouter.Remove(id) },
			)
		}

		// 向 etcd 注册本机 State 服务端点，供 Gateway 发现与故障切换
		stopStateReg, err = reg.RegisterServiceEndpoint(ctx, domain.ServiceEndpoint{
			Role:    "state",
			SvcID:   *svcID,
			RPCAddr: advRPC,
		}, 10)
		if err != nil {
			log.Fatalf("[state:%s] etcd register state endpoint failed: %v", *svcID, err)
		}
	}

	// 启动 State 内部 gRPC 服务
	grpcSrv := transport.NewServer()
	rpcx.RegisterStateServer(grpcSrv, stateSvc, gwPool)

	go func() {
		log.Printf("[state:%s] started gRPC=%s | Redis=%s | SessionLease=%s", *svcID, advRPC, *redisAddr, *sessionLease)
		if err := grpcSrv.Serve(ln); err != nil {
			log.Printf("[state:%s] grpc serve exited: %v", *svcID, err)
		}
	}()

	// 等待退出信号并按序摘除注册、停止监听与优雅关闭 gRPC 服务
	<-ctx.Done()
	log.Printf("[state:%s] shutting down gracefully...", *svcID)
	if stopStateReg != nil {
		stopStateReg()
	}
	if stopGWWatch != nil {
		stopGWWatch()
	}
	if stopWorkerWatch != nil {
		stopWorkerWatch()
	}
	grpcSrv.GracefulStop()
}

// splitCSV 将逗号分隔的字符串拆分为去空白的非空切片。
func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
