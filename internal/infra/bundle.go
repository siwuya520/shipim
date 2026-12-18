// Package infra 负责基础设施适配层的装配：按配置把各 Store 的生产实现组装成 Bundle 注入业务层。
//
// 业务层只依赖 internal/domain/ports.go 中的接口，不感知具体存储；
// 纯内存实现见 internal/infra/memory 子包（单测与本地开发用）。
package infra

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/infra/etcdreg"
	"github.com/shipim/shipim/internal/infra/kafkabus"
	"github.com/shipim/shipim/internal/infra/mongostore"
	"github.com/shipim/shipim/internal/infra/mysqlstore"
	"github.com/shipim/shipim/internal/infra/redisstore"
)

// RealConfig 集中管理生产/本地 Docker 中间件连接参数（默认对接 deploy/docker-compose.yml）。
//
// 所有字段均可省略：DefaultRealConfig 会逐项填充默认值，调用方只覆盖需要改的项。
// 但若把连接地址/DSN 显式置空，OpenReal 中对应的拨号会失败并直接返回错误；
// 因此生产环境必须保证 RedisAddr、MySQLDSN、MongoURI、KafkaBrokers、EtcdEndpoints 真实可达。
// RequireDurableKafka 不是连接参数，只决定是否强制校验 Kafka 持久化配置。
type RealConfig struct {
	RedisAddr                    string   // Redis 服务地址（host:port）
	MySQLDSN                     string   // MySQL 数据源连接串（DSN）
	MongoURI                     string   // MongoDB 副本集或分片集群连接 URI
	MongoDB                      string   // MongoDB 目标数据库名
	KafkaBrokers                 []string // Kafka Broker 节点地址列表
	KafkaTopic                   string   // Kafka 消息总线主 Topic 名称
	KafkaGroup                   string   // Kafka 消费者组名称
	KafkaMaxBatch                int
	KafkaConversationConcurrency int
	RequireDurableKafka          bool     // 是否强制校验 Kafka 生产级持久化配置（min.insync.replicas / 副本数 / 禁用脏选主）
	EtcdEndpoints                []string // etcd 集群节点地址列表
	EtcdPrefix                   string   // etcd 网关服务注册的根前缀
}

// DefaultRealConfig 返回对接 deploy/docker-compose.yml 的默认配置，并支持通过环境变量覆盖。
func DefaultRealConfig() RealConfig {
	cfg := RealConfig{
		RedisAddr:                    envOr("SHIPIM_REDIS_ADDR", "127.0.0.1:6379"),
		MySQLDSN:                     envOr("SHIPIM_MYSQL_DSN", "root:shipim_dev_password@tcp(127.0.0.1:3306)/shipim?parseTime=true&charset=utf8mb4"),
		MongoURI:                     envOr("SHIPIM_MONGO_URI", "mongodb://127.0.0.1:27017"),
		MongoDB:                      envOr("SHIPIM_MONGO_DB", "shipim"),
		KafkaBrokers:                 strings.Split(envOr("SHIPIM_KAFKA_BROKERS", "127.0.0.1:19092"), ","),
		KafkaTopic:                   envOr("SHIPIM_KAFKA_TOPIC", "shipim.messages"),
		KafkaGroup:                   envOr("SHIPIM_KAFKA_GROUP", "shipim-transfer"),
		KafkaMaxBatch:                2000,
		KafkaConversationConcurrency: 64,
		EtcdEndpoints:                strings.Split(envOr("SHIPIM_ETCD_ENDPOINTS", "127.0.0.1:2379"), ","),
		EtcdPrefix:                   envOr("SHIPIM_ETCD_PREFIX", etcdreg.DefaultPrefix),
	}
	return cfg
}

// envOr 读取指定环境变量并去除首尾空白；若未设置或为空则返回默认值 def。
func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

// RealBundle 聚合全部 5 个真实基础设施适配层实例，并统一管理优雅关闭。
//
// OpenReal 成功时每个字段都非 nil，调用方可直接注入业务层；
// 任一中间件初始化失败时 OpenReal 会回收已建立的连接并返回 nil Bundle，
// 因此只有在 err == nil 时这些字段才可用。
// Close 对每个字段做了 nil 判断，允许在部分初始化的半成品上安全调用。
type RealBundle struct {
	RedisClient *redis.Client                // 底层 Redis 客户端连接池
	Routes      *redisstore.RouteStore       // 基于 Redis 的多端在线路由存储
	Idemp       *redisstore.IdempotencyStore // 基于 Redis 的消息发送幂等存储
	SeqAlloc    *redisstore.SeqAllocator     // 基于 Redis Lua 与 MongoDB 兜底的防回退会话序号分配器
	Timeline    *mongostore.TimelineStore    // 基于 MongoDB 副本集事务的 100 条分桶时间线存储
	Convs       *mysqlstore.ConvStore        // 基于 MySQL InnoDB 的账号、群组与用户会话状态存储
	Bus         *kafkabus.EventBus           // 基于 Kafka 的按会话分区保序消息总线
	Etcd        *etcdreg.Registry            // 基于 etcd 租约与 Watch 的服务注册发现客户端
}

// OpenReal 连接真实 Redis、MySQL、MongoDB、Kafka 与 etcd，返回可直接注入业务层的完整基础设施束。
func OpenReal(ctx context.Context, cfg RealConfig) (*RealBundle, error) {
	// 逐段填充各字段：中途失败时未赋值的字段保持 nil，交给下面的 cleanupOnErr 统一回收
	b := &RealBundle{}
	// 任意后续中间件初始化失败时，统一回收已建立的连接，避免句柄泄漏
	cleanupOnErr := func() { b.Close() }

	// 1. Redis（多端路由 / 幂等 / Lua 防回退 Seq）
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("connect redis (%s) failed: %w", cfg.RedisAddr, err)
	}
	b.RedisClient = rdb
	b.Routes = redisstore.NewRouteStore(rdb)
	b.Idemp = redisstore.NewIdempotencyStore(rdb)

	// 2. MongoDB（100 条分桶 Timeline + 会话最大已落库序号）
	tl, err := mongostore.NewTimelineStore(ctx, cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("connect mongodb (%s) failed: %w", cfg.MongoURI, err)
	}
	b.Timeline = tl
	// 序号分配器依赖 MongoDB TimelineStore 作为冷启动/缓存失效时的水位兜底（步长缓存 1000）
	b.SeqAlloc = redisstore.NewSeqAllocator(rdb, tl, 1000)

	// 3. MySQL（群成员版本号 + 三游标用户会话）
	cs, err := mysqlstore.NewConvStore(ctx, cfg.MySQLDSN)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("connect mysql failed: %w", err)
	}
	b.Convs = cs

	// 4. Kafka（按 conv_id 分区保序的消息总线）
	bus, err := kafkabus.NewEventBus(ctx, kafkabus.Config{
		Brokers:                 cfg.KafkaBrokers,
		Topic:                   cfg.KafkaTopic,
		ConsumerGroup:           cfg.KafkaGroup,
		RequireDurableTopic:     cfg.RequireDurableKafka,
		Partitions:              8,
		MaxBatch:                cfg.KafkaMaxBatch,
		ConversationConcurrency: cfg.KafkaConversationConcurrency,
		MaxWait:                 10 * time.Millisecond,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("connect kafka (%v) failed: %w", cfg.KafkaBrokers, err)
	}
	b.Bus = bus

	// 5. etcd（Gateway 租约注册 + Login/Navigator Watch 发现）
	reg, err := etcdreg.NewRegistry(cfg.EtcdEndpoints, cfg.EtcdPrefix)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("connect etcd (%v) failed: %w", cfg.EtcdEndpoints, err)
	}
	b.Etcd = reg

	return b, nil
}

// Close 按依赖倒序安全关闭所有真实中间件连接。
func (b *RealBundle) Close() {
	// 先停止 Kafka 消费与生产，避免关闭期间仍有消息流入下游存储
	if b.Bus != nil {
		b.Bus.Stop()
	}
	// 关闭 etcd 客户端，触发底层租约与 Watch 通道释放
	if b.Etcd != nil {
		_ = b.Etcd.Close()
	}
	// 关闭 MySQL 连接池
	if b.Convs != nil {
		_ = b.Convs.Close()
	}
	// 限时断开 MongoDB 连接
	if b.Timeline != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = b.Timeline.Close(ctx)
		cancel()
	}
	// 最后关闭 Redis 客户端
	if b.RedisClient != nil {
		_ = b.RedisClient.Close()
	}
}
