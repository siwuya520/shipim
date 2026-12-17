//go:build linux

// 本文件是 Gateway 进程（有状态公网长连接接入层）的 Linux 入口：
// 启用自研 epoll reactor 维护公网 TCP 长连接，并以 gRPC 服务端接收 State/Worker 的反向推送与踢人指令。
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

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra/etcdreg"
	"github.com/shipim/shipim/internal/rpcx"
)

// 进程 2：独立部署的 Gateway 公网长连接接入层：
//   - Linux 启用 64 位 connID 事件编码 + FDGuard 保护的原生 EPOLLONESHOT；
//   - 通过 etcd 服务发现（辅以静态多地址降级）动态维护到多台 State 控制面与多台 IM Worker 的高可用路由与故障切换。
//
// 启动顺序（不可随意调换）：
//  1. 解析配置并校验生产密钥：尽早失败，避免端口已监听后才因参数非法退出；
//  2. 加载 RPC 传输配置并监听退出信号：先备好停机通道，后续任意步骤失败都能走统一清理；
//  3. 监听 gRPC 端口并确定对外通告地址：地址必须先确定，对端才能正确回调；
//  4. 装配 State/Worker 客户端并启动公网 TCP 接入：依赖就绪后才开放用户入口；
//  5. 启动内部 gRPC 服务：至此 Gateway 已能处理推送、踢人与路由块安装；
//  6. 注册 etcd 并启动 Watch：服务完全可用后才对集群可见，避免流量打入未就绪实例；
//  7. 收到退出信号后按“先摘注册、停 Watch，再停 TCP/gRPC”的顺序排空，防止下线后仍有新连接涌入。
func main() {
	// 解析命令行启动参数
	svcID := flag.String("svc-id", "gw-1", "unique gateway service ID")
	appID := flag.String("app-id", "gourmet", "tenant app_id (empty = shared)")
	zone := flag.String("zone", "zone-a", "availability zone / fault domain")
	tcpAddr := flag.String("tcp", "127.0.0.1:9001", "public TCP listen address")
	grpcAddr := flag.String("grpc", "127.0.0.1:9101", "internal gRPC listen address")
	advertiseGRPC := flag.String("advertise-grpc", "", "internal gRPC address registered to etcd (defaults to --grpc)")
	stateGRPC := flag.String("state-grpc", "127.0.0.1:9200", "comma-separated State gRPC endpoints (or svc=addr pairs)")
	workerGRPC := flag.String("worker-grpc", "worker-1=127.0.0.1:9300", "comma-separated Worker gRPC endpoints (svc=addr or addr)")
	etcdEndpoints := flag.String("etcd", "127.0.0.1:2379", "comma-separated etcd endpoints (empty to disable)")
	etcdPrefix := flag.String("etcd-prefix", etcdreg.DefaultPrefix, "etcd gateway key prefix")
	maxConn := flag.Int64("max-conn", 50000, "max concurrent TCP connections")
	safeEgress := flag.Int64("safe-egress-bps", 20*1024*1024, "safe egress bandwidth budget (bytes/sec)")
	nodeID := flag.Int64("node-id", 0, "snowflake node ID (0 = auto-derive distinct ID from --svc-id)")
	useEpoll := flag.Bool("epoll", true, "enable Linux EPOLLONESHOT reactor")
	roomSecret := flag.String("room-secret", os.Getenv("SHIPIM_ROOM_SECRET"), "HMAC-SHA256 secret for live room_token verification")
	maxRooms := flag.Int("max-rooms-per-conn", gateway.DefaultMaxRoomsPerConn, "max concurrent local rooms per connection")
	dev := flag.Bool("dev", os.Getenv("SHIPIM_DEV_MODE") == "1", "enable local development defaults")
	hotGuilds := flag.Bool("hot-guilds", false, "enable versioned guild subscriptions through State")
	flag.Parse()
	// 生产环境强制校验房间令牌密钥，禁止使用空密钥或默认测试密钥
	if !*dev && (strings.TrimSpace(*roomSecret) == "" || *roomSecret == domain.DefaultRoomTokenSecret) {
		log.Fatal("[gateway] production requires a private room-token secret")
	}

	// 加载内部 RPC 传输安全配置（生产启用 mTLS，开发模式可降级）
	transport, err := rpcx.LoadTransport(*dev, "gateway")
	if err != nil {
		log.Fatalf("[gateway] configure internal RPC: %v", err)
	}

	// 监听系统终止信号，用于优雅排空与关闭
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 监听内部 gRPC 端口，接收来自 State/Worker 的下行推送与踢人指令
	rpcLn, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("[gateway:%s] listen grpc %s failed: %v", *svcID, *grpcAddr, err)
	}
	// 计算向 etcd 注册的对外通告 gRPC 地址
	advRPC := *advertiseGRPC
	if advRPC == "" {
		advRPC = rpcLn.Addr().String()
	}

	// 初始化支持多节点故障切换的 State 控制面客户端
	stateCli, err := rpcx.NewFailoverStateClient(advRPC, *stateGRPC, transport)
	if err != nil {
		log.Fatalf("[gateway:%s] init state failover client (%s) failed: %v", *svcID, *stateGRPC, err)
	}
	defer stateCli.Close()

	// 初始化 IM Worker 业务路由客户端
	workerCli, err := rpcx.NewBalancedWorkerRouterClient(*workerGRPC, transport)
	if err != nil {
		log.Fatalf("[gateway:%s] init worker router (%s) failed: %v", *svcID, *workerGRPC, err)
	}
	defer workerCli.Close()

	// 构造并启动 Gateway 公网 TCP 接入服务
	gw := gateway.New(gateway.Config{
		HotGuilds:               *hotGuilds,
		SvcID:                   *svcID,
		AppID:                   *appID,
		ListenAddr:              *tcpAddr,
		RPCAddr:                 advRPC,
		Zone:                    *zone,
		MaxConn:                 *maxConn,
		SafeEgressBudget:        *safeEgress,
		UseEpoll:                *useEpoll,
		NodeID:                  *nodeID,
		RoomTokenSecret:         *roomSecret,
		RequireTenantRoomAccess: !*dev,
		MaxRoomsPerConn:         *maxRooms,
		Biz:                     workerCli,
	}, stateCli)
	if err := gw.Start(); err != nil {
		log.Fatalf("[gateway:%s] start TCP failed: %v", *svcID, err)
	}

	// 注册并启动内部 gRPC 服务端
	grpcSrv := transport.NewServer()
	rpcx.RegisterGatewayServer(grpcSrv, gw)
	go func() {
		if err := grpcSrv.Serve(rpcLn); err != nil {
			log.Printf("[gateway:%s] grpc serve exited: %v", *svcID, err)
		}
	}()

	// 若配置了 etcd，则订阅 State/Worker 动态端点并周期性上报本机 Gateway 负载快照
	var stopReg, stopStateWatch, stopWorkerWatch func()
	if strings.TrimSpace(*etcdEndpoints) != "" {
		reg, err := etcdreg.NewRegistry(splitCSV(*etcdEndpoints), *etcdPrefix)
		if err != nil {
			log.Fatalf("[gateway:%s] connect etcd failed: %v", *svcID, err)
		}
		defer reg.Close()

		// 监听 State 节点上下线，动态维护故障切换列表
		stopStateWatch, err = reg.WatchServiceEndpoints(ctx, "state",
			func(ep domain.ServiceEndpoint) { _ = stateCli.Upsert(ep.SvcID, ep.RPCAddr) },
			func(id string) { stateCli.Remove(id) },
		)
		if err != nil {
			log.Fatalf("[gateway:%s] etcd watch state endpoints failed: %v", *svcID, err)
		}

		// 监听 Worker 节点上下线，动态更新业务路由池
		stopWorkerWatch, err = reg.WatchServiceEndpoints(ctx, "worker",
			func(ep domain.ServiceEndpoint) { _ = workerCli.Upsert(ep.SvcID, ep.RPCAddr) },
			func(id string) { workerCli.Remove(id) },
		)
		if err != nil {
			log.Fatalf("[gateway:%s] etcd watch worker endpoints failed: %v", *svcID, err)
		}

		// 注册本机 Gateway 节点并开启租约保活与负载上报
		stopReg, err = reg.RegisterGateway(ctx, gw, 10, time.Second)
		if err != nil {
			log.Fatalf("[gateway:%s] etcd RegisterGateway failed: %v", *svcID, err)
		}
	}

	log.Printf("[gateway:%s] started TCP=%s | gRPC=%s | State=%s | Worker=%s | Zone=%s",
		*svcID, gw.Addr(), advRPC, *stateGRPC, *workerGRPC, *zone)

	// 阻塞等待退出信号，随后按顺序摘除注册、停止监听并优雅关闭 TCP 与 gRPC 服务
	<-ctx.Done()
	log.Printf("[gateway:%s] draining and shutting down...", *svcID)
	if stopReg != nil {
		stopReg()
	}
	if stopStateWatch != nil {
		stopStateWatch()
	}
	if stopWorkerWatch != nil {
		stopWorkerWatch()
	}
	gw.Stop()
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
