// 本文件是 Worker 进程（IM 消息核心中台）的入口：承接上行消息、增量同步、已读与撤回，
// 并通过 Kafka 消费管道与 MongoDB 副本集事务完成消息持久化与摘要投影补偿。
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/rpcx"
	"github.com/shipim/shipim/internal/transfer"
	"github.com/shipim/shipim/pkg/snowflake"
)

// 进程 4：独立部署的 IM Worker 消息核心中台：
//   - 统一采用 MongoDB 副本集事务完成 Seq 发号、绑定、Write-Once 分桶与水位推进；
//   - 启动独立后台摘要投影补偿器（扫描 projected_seq < readable_seq），与 Kafka writer_epoch 完全隔离；
//   - 在 etcd 独占发号节点号、注册 worker 服务端点，支撑 Gateway 动态分流与故障切换。
//
// 启动顺序（不可随意调换）：
//  1. 加载真实基础设施默认配置并解析命令行参数：尽早校验参数，避免部分初始化后再失败；
//  2. 加载 RPC 传输配置并监听退出信号：先备好停机通道与取消源，后台协程都依赖它退出；
//  3. 一次性打开 Redis/MySQL/MongoDB/Kafka/etcd 连接：业务组件构造前必须确保依赖可用；
//  4. 初始化 Gateway 下行连接池并加载静态映射与 Watch：分发器推送依赖它；
//  5. 构造会话分发器与消息核心服务，并挂载下行钩子与会话校验器：完成核心依赖装配；
//  6. 按 role 启动后台摘要补偿、撤回 Outbox 与 Kafka 消费管道：先于对外服务，避免消息积压；
//  7. 最后监听 gRPC 端口、注册 worker 端点并启动服务：服务完全就绪后才对 Gateway 可见；
//  8. 收到退出信号后先摘 etcd 注册、再停 gRPC 与各后台管道，保证在途消息被排空。
func main() {
	// 加载真实基础设施默认配置并解析命令行参数
	def := infra.DefaultRealConfig()
	svcID := flag.String("svc-id", "worker-1", "unique Worker service ID (matches Login WorkerSvcID)")
	grpcAddr := flag.String("grpc", "127.0.0.1:9300", "internal gRPC listen address (used in role=all|msgcore)")
	advertiseGRPC := flag.String("advertise-grpc", "", "internal gRPC address registered to etcd (defaults to --grpc)")
	role := flag.String("role", "all", "worker role: all | msgcore | transfer")
	nodeID := flag.Int64("node-id", 1, "Snowflake node ID (0..1023); defaults to N for --svc-id=worker-N")
	gatewaysSpec := flag.String("gateways", "", "optional static gateways map: gw-1=127.0.0.1:9101,gw-2=127.0.0.1:9102")
	redisAddr := flag.String("redis", def.RedisAddr, "Redis address")
	mysqlDSN := flag.String("mysql", def.MySQLDSN, "MySQL DSN")
	mongoURI := flag.String("mongo", def.MongoURI, "MongoDB Replica Set URI")
	mongoDB := flag.String("mongo-db", def.MongoDB, "MongoDB database name")
	kafkaBrokers := flag.String("kafka", strings.Join(def.KafkaBrokers, ","), "comma-separated Kafka brokers")
	kafkaTopic := flag.String("kafka-topic", def.KafkaTopic, "Kafka messages topic")
	kafkaGroup := flag.String("kafka-group", def.KafkaGroup, "Kafka consumer group")
	kafkaBatch := flag.Int("kafka-max-batch", def.KafkaMaxBatch, "maximum records per poll")
	kafkaConcurrency := flag.Int("kafka-concurrency", def.KafkaConversationConcurrency, "concurrent conversations across all partitions (0: serial within each partition)")
	etcdEndpoints := flag.String("etcd", strings.Join(def.EtcdEndpoints, ","), "comma-separated etcd endpoints")
	etcdPrefix := flag.String("etcd-prefix", def.EtcdPrefix, "etcd gateway key prefix")
	dev := flag.Bool("dev", os.Getenv("SHIPIM_DEV_MODE") == "1", "enable local development defaults")
	routeTTL := flag.Duration("route-cache-ttl", 10*time.Second, "Roomwire route cache lifetime")
	flag.Parse()
	if *kafkaConcurrency < 0 || *kafkaBatch < 1 {
		log.Fatal("kafka-concurrency must be non-negative and kafka-max-batch positive")
	}
	servesMsgCore := *role == "all" || *role == "msgcore"
	if servesMsgCore {
		nodeIDSet := false
		flag.Visit(func(f *flag.Flag) {
			nodeIDSet = nodeIDSet || f.Name == "node-id"
		})
		if !nodeIDSet {
			if suffix, ok := strings.CutPrefix(*svcID, "worker-"); ok {
				if derived, err := strconv.ParseInt(suffix, 10, 64); err == nil {
					*nodeID = derived
				}
			}
		}
		if *nodeID < 0 || *nodeID > snowflake.MaxNodeID {
			log.Fatalf("[worker:%s] node ID %d outside range 0..%d", *svcID, *nodeID, snowflake.MaxNodeID)
		}
	}

	// 加载内部 RPC 传输安全配置
	transport, err := rpcx.LoadTransport(*dev, "worker")
	if err != nil {
		log.Fatalf("[worker] configure internal RPC: %v", err)
	}

	// 监听系统终止信号，用于优雅停机
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 组装真实基础设施配置并一次性打开 Redis/MySQL/MongoDB/Kafka/etcd 连接
	cfg := infra.RealConfig{
		RedisAddr:                    *redisAddr,
		MySQLDSN:                     *mysqlDSN,
		MongoURI:                     *mongoURI,
		MongoDB:                      *mongoDB,
		KafkaBrokers:                 splitCSV(*kafkaBrokers),
		KafkaTopic:                   *kafkaTopic,
		KafkaGroup:                   *kafkaGroup,
		KafkaMaxBatch:                *kafkaBatch,
		KafkaConversationConcurrency: *kafkaConcurrency,
		RequireDurableKafka:          !*dev,
		EtcdEndpoints:                splitCSV(*etcdEndpoints),
		EtcdPrefix:                   *etcdPrefix,
	}
	bundle, err := infra.OpenReal(ctx, cfg)
	if err != nil {
		log.Fatalf("[worker:%s] open real infra failed: %v", *svcID, err)
	}
	defer bundle.Close()

	// 初始化 Gateway 下行推送连接池（支持静态配置与 etcd 动态发现）
	gwPool := rpcx.NewGatewayPool(transport)
	defer gwPool.Close()
	if *gatewaysSpec != "" {
		if err := gwPool.UpsertMany(*gatewaysSpec); err != nil {
			log.Fatalf("[worker:%s] init static gateways failed: %v", *svcID, err)
		}
	}
	if bundle.Etcd != nil {
		stopWatch, err := bundle.Etcd.WatchGatewayNodes(ctx,
			func(n domain.GatewayNode) {
				if n.RPCAddr != "" {
					_, _ = gwPool.Upsert(n.SvcID, n.RPCAddr)
				}
			},
			func(id, _ string) {
				gwPool.Remove(id)
			},
		)
		if err != nil {
			log.Fatalf("[worker:%s] etcd watch gateways failed: %v", *svcID, err)
		}
		defer stopWatch()
	}

	// 构建会话下行分发器（含超大群分块推送与摘要变更合并器）
	dispatcher := conv.NewDispatcher(conv.Config{
		RouteCacheTTL:       *routeTTL,
		LargeGroupThreshold: 200,
		ActorShards:         16,
		CommitShards:        64,
		CommitQueueSize:     1024, // 提高单分片突发缓冲，避免高并发推送丢批
		ChangeMergerBatch:   50,
		ChangeMergerWait:    15 * time.Millisecond,
	}, bundle.Convs, bundle.Routes, gwPool)
	defer dispatcher.Stop()
	if *dev {
		go func() {
			tick := time.NewTicker(10 * time.Second)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					direct, hotPush, installs, savedBytes, attempted, dropped := dispatcher.MetricsSnapshot()
					log.Printf("[worker:%s] private_init_writes=%d direct=%d roomwire_hot=%d roomwire_installs=%d saved_bytes=%d dropped_push_batches=%d attempted_connections=%d dropped_connections=%d", *svcID, bundle.Convs.PrivateInitWrites(), direct, hotPush, installs, savedBytes, dispatcher.DroppedPushBatches(), attempted, dropped)
				}
			}
		}()
	}

	// 构建消息核心服务，挂载下行分发钩子与会话在线/封禁校验器
	msgSvc := msgcore.New(*nodeID, bundle.Idemp, bundle.Bus, bundle.Timeline, bundle.Convs)
	msgSvc.SetDownlinkHook(dispatcher)
	msgSvc.SetSessionValidator(bundle.Routes)

	// 当角色包含 transfer 时，启动后台摘要补偿、撤回 Outbox 与 Kafka 持久化消费管道
	if *role == "all" || *role == "transfer" {
		log.Printf("[worker:%s] Kafka conversation concurrency=%d max batch=%d", *svcID, *kafkaConcurrency, *kafkaBatch)
		dispatcher.StartProjectionRecovery(bundle.Timeline)
		outboxDone := make(chan struct{})
		go func() {
			defer close(outboxDone)
			msgSvc.RunRecallOutbox(ctx)
		}()
		defer func() {
			stop()
			<-outboxDone
		}()
		// 传 seq=nil：正式启用 MongoDB 副本集 CommitBatchTx 统一事务发号，取消跨 Redis-Mongo 发号双写
		pipe := transfer.NewDurable(bundle.Bus, bundle.Timeline, dispatcher)
		pipe.SetGuildStore(bundle.Convs)
		if err := pipe.Start(ctx); err != nil {
			log.Fatalf("[worker:%s] transfer start failed: %v", *svcID, err)
		}
		log.Printf("[worker:%s] MsgTransfer started consuming Kafka topic=%s group=%s (unified MongoDB ReplicaSet seq)", *svcID, cfg.KafkaTopic, cfg.KafkaGroup)
	}

	// 当角色包含 msgcore 时，启动内部 gRPC 服务并向 etcd 注册 worker 端点
	var grpcSrv *rpcx.ServerHandle
	var stopWorkerReg func()
	var nodeLeaseDone <-chan struct{}
	if servesMsgCore {
		ln, err := net.Listen("tcp", *grpcAddr)
		if err != nil {
			log.Fatalf("[worker:%s] listen grpc %s failed: %v", *svcID, *grpcAddr, err)
		}
		advRPC := *advertiseGRPC
		if advRPC == "" {
			advRPC = ln.Addr().String()
		}
		nodeLease, err := bundle.Etcd.ClaimWorkerNode(ctx, *nodeID, *svcID)
		if err != nil {
			log.Fatalf("[worker:%s] claim node ID %d: %v", *svcID, *nodeID, err)
		}
		defer nodeLease.Release()
		nodeLeaseDone = nodeLease.Done()
		msgSvc.SetMessageIDGuard(nodeLease.Valid)
		srv := transport.NewServer()
		rpcx.RegisterWorkerServer(srv, msgSvc, dispatcher)
		grpcSrv = &rpcx.ServerHandle{Addr: advRPC, Stop: srv.GracefulStop}

		stopWorkerReg, err = bundle.Etcd.RegisterServiceEndpoint(ctx, domain.ServiceEndpoint{
			Role:    "worker",
			SvcID:   *svcID,
			RPCAddr: advRPC,
		}, 10)
		if err != nil {
			nodeLease.Release()
			log.Fatalf("[worker:%s] etcd register worker endpoint failed: %v", *svcID, err)
		}

		go func() {
			log.Printf("[worker:%s] started role=%s node_id=%d gRPC=%s", *svcID, *role, *nodeID, advRPC)
			if err := srv.Serve(ln); err != nil {
				log.Printf("[worker:%s] grpc serve exited: %v", *svcID, err)
			}
		}()
	} else {
		log.Printf("[worker:%s] started standalone role=transfer (no gRPC listener)", *svcID)
	}

	// 阻塞等待退出信号并优雅摘除注册、停止 gRPC 服务
	select {
	case <-ctx.Done():
	case <-nodeLeaseDone:
		if ctx.Err() == nil {
			log.Printf("[worker:%s] lost Snowflake node ID %d", *svcID, *nodeID)
		}
	}
	log.Printf("[worker:%s] shutting down gracefully...", *svcID)
	if stopWorkerReg != nil {
		stopWorkerReg()
	}
	if grpcSrv != nil {
		grpcSrv.Stop()
	}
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
