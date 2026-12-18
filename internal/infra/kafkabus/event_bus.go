// Package kafkabus 实现 domain.EventBus 与 domain.RebalanceAwareEventBus：基于 franz-go 的 Kafka 生产者与消费者封装。
//
// 分区键：Publish 用 convKey（'<app_id>|<conv_id>'）作 Key，分区器选 StickyKeyPartitioner，
// 保证同一会话的消息稳定落同一分区并被同一消费者串行处理，这是会话内 seq 有序的前提；
// 分区数变更会破坏该稳定性，因此生产环境应预先规划分区数。
// 投递语义：生产者用 AllISRAcks 等待所有同步副本确认，配合消费端连续位点提交实现 at-least-once；
// 下游 handler 必须幂等，实际由 TimelineStore 的 dedupKey 绑定与 Write-Once 槽位承担。
// 位点提交：只在批次全部处理成功后提交该分区最高连续完成记录，失败后缀绝不越过，避免跨洞提交造成消息丢失。
// 重平衡：Assigned 初始化分区状态，Revoked 优雅取消并同步提交已完成位点，Lost 因已失去所有权只取消不提交；
// 消费周期遇围栏错误时取消整个周期并退避重建客户端，重新入组后由新消费者申请写代数。
// 批量与背压：单分区同一时刻只有一个在途批次，处理期间 PauseFetchPartitions，处理并提位后才 Resume，
// 把 Kafka 拉取速度压到下游处理能力，防止无界堆积。
package kafkabus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// MaxBatch 与 MaxWait 共同决定单分区批次规模，进而影响失败重试时需从已提交位点重放的消息量。
// Config 配置 Kafka 消息总线参数。
type Config struct {
	Brokers                 []string      // Kafka Broker 节点地址列表
	Topic                   string        // 消息总线目标 Topic 名称
	ConsumerGroup           string        // 消费者组名称
	Partitions              int32         // 非严格模式下自动创建 Topic 时的默认分区数
	MaxBatch                int           // 单次 PollRecords 最大拉取消息条数
	ConversationConcurrency int           // 单消费周期所有分区共享的会话处理上限，0 保留分区内串行
	MaxWait                 time.Duration // 单次 Poll/Fetch 的最大等待时长
	RetryInitial            time.Duration // 消费处理失败或重建消费周期的初始退避时长
	RetryMax                time.Duration // 消费处理失败指数退避的最大上限时长
	RequireDurableTopic     bool          // 是否强制校验预创建 Topic 的生产级持久化配置（min.insync.replicas / 副本数 / 禁用脏选主）
}

// 选 StickyKeyPartitioner 而非轮询，是为了让同一 Key 在分区数不变时始终落到同一分区。
// NewKeyPartitioner 返回开启严格 Key 哈希分区的 Kafka 分区器（保证相同 "<app_id>|<conv_id>" 必然落入同一分区）。
func NewKeyPartitioner() kgo.Partitioner {
	return kgo.StickyKeyPartitioner(nil)
}

// lastGood 只能是最高连续完成记录：中途若有失败记录，即便后面处理成功也不能提交更靠后的位点。
// partitionState 维护单个已分配分区在当前消费周期内的运行状态与连续提交位点。
type partitionState struct {
	ctx      context.Context    // 分区级生命周期上下文（分区被撤销或丢失时立即取消）
	cancel   context.CancelFunc // 取消当前分区处理协程的触发函数
	lastGood *kgo.Record        // 当前批次已处理成功的最高连续记录，等待主循环统一提交 offset
	busy     bool               // 标记该分区是否已有在途批次正在后台协程处理（期间已暂停该分区拉取）
}

// producer 与所有后台消费协程共享 b.ctx 生命周期；Stop 先取消再等待 wg，保证不会在提交途中被关闭。
// EventBus 封装基于 Kafka（franz-go）的生产者与支持分区生命周期回调、严格连续位点提交的消费者总线。
type EventBus struct {
	cfg      Config      // 消息总线配置副本
	producer *kgo.Client // 同步持久化生产者客户端（AllISRAcks）

	ctx    context.Context    // 总线全局生命周期上下文
	cancel context.CancelFunc // 停止总线所有消费循环的取消函数
	wg     sync.WaitGroup     // 等待所有后台消费守护协程安全退出
}

// NewEventBus 初始化 Kafka 生产者、探测连通性并校验或准备目标 Topic。
func NewEventBus(ctx context.Context, cfg Config) (*EventBus, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafkabus: brokers required")
	}
	if cfg.Topic == "" {
		cfg.Topic = "shipim.messages"
	}
	if cfg.ConsumerGroup == "" {
		cfg.ConsumerGroup = "shipim-transfer"
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 8
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 100
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 15 * time.Millisecond
	}
	if cfg.RetryInitial <= 0 {
		cfg.RetryInitial = 20 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 500 * time.Millisecond
	}

	// 生产者强制使用 Key 哈希分区与 AllISRAcks（等待所有 ISR 副本落盘确认），配合 2ms 攒批平衡吞吐与延迟
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordPartitioner(NewKeyPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(2*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("kafkabus: init producer failed: %w", err)
	}
	if err := prod.Ping(ctx); err != nil {
		prod.Close()
		return nil, fmt.Errorf("kafkabus: ping kafka failed: %w", err)
	}

	// 根据运行模式校验生产级持久化 Topic，或在开发模式下幂等自动建 Topic
	adm := kadm.NewClient(prod)
	if cfg.RequireDurableTopic {
		err = requireDurableTopic(ctx, adm, cfg.Topic)
	} else {
		var outcomes kadm.CreateTopicResponses
		outcomes, err = adm.CreateTopics(ctx, cfg.Partitions, 1, nil, cfg.Topic)
		if err == nil {
			outcome, ok := outcomes[cfg.Topic]
			if !ok {
				err = fmt.Errorf("missing create response for Kafka topic %s", cfg.Topic)
			} else if !errors.Is(outcome.Err, kerr.TopicAlreadyExists) {
				err = outcome.Err
			}
		}
	}
	if err != nil {
		prod.Close()
		return nil, fmt.Errorf("prepare Kafka topic %s: %w", cfg.Topic, err)
	}

	bCtx, cancel := context.WithCancel(context.Background())
	return &EventBus{
		cfg:      cfg,
		producer: prod,
		ctx:      bCtx,
		cancel:   cancel,
	}, nil
}

// 这些校验避免生产 Topic 被自动建成单副本、允许脏选主的配置，否则 Broker 故障时已确认消息仍可能丢失。
// requireDurableTopic 强制校验生产环境预创建的 Kafka Topic 满足高可靠持久化要求：
// 必须存在且有可用分区、min.insync.replicas >= 2、禁用 unclean leader election、且每个分区副本数 >= max(3, minISR)。
func requireDurableTopic(ctx context.Context, adm *kadm.Client, name string) error {
	topics, err := adm.ListTopics(ctx, name)
	if err != nil {
		return err
	}
	topic, exists := topics[name]
	if !exists {
		return fmt.Errorf("production requires a pre-created Kafka topic %s: %w", name, kerr.UnknownTopicOrPartition)
	}
	if topic.Err != nil {
		return topic.Err
	}
	if len(topic.Partitions) == 0 {
		return fmt.Errorf("production requires a pre-created Kafka topic with available partitions: %s", name)
	}
	configs, err := adm.DescribeTopicConfigs(ctx, name)
	if err != nil {
		return err
	}
	cfg, err := configs.On(name, nil)
	if err != nil {
		return err
	}
	if cfg.Err != nil {
		return cfg.Err
	}
	minISR := 0
	cleanLeaderElection := false
	for _, entry := range cfg.Configs {
		switch entry.Key {
		case "min.insync.replicas":
			minISR, _ = strconv.Atoi(entry.MaybeValue())
		case "unclean.leader.election.enable":
			cleanLeaderElection = entry.MaybeValue() == "false"
		}
	}
	if minISR < 2 {
		return fmt.Errorf("min.insync.replicas must be at least 2")
	}
	if !cleanLeaderElection {
		return fmt.Errorf("unclean leader election must be disabled")
	}
	for id, partition := range topic.Partitions {
		if partition.Err != nil {
			return partition.Err
		}
		if len(partition.Replicas) < max(3, minISR) {
			return fmt.Errorf("partition %d needs at least %d replicas", id, max(3, minISR))
		}
	}
	return nil
}

// 由 MsgCore 在受理上行消息后调用；partitionKey 通常是 convKey，等待 ISR 确认后才返回，
// 因此 ProduceSync 的同步等待直接计入上行回执时延。
// Publish 将单条领域消息序列化后按 partitionKey 同步写入 Kafka，等待 ISR 确认。
func (b *EventBus) Publish(ctx context.Context, partitionKey string, msg domain.Message) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	rec := &kgo.Record{
		Topic: b.cfg.Topic,
		Key:   []byte(partitionKey),
		Value: raw,
	}
	return b.producer.ProduceSync(ctx, rec).FirstErr()
}

// 调用方只关心按会话键聚合的批次，无需感知分区号与重平衡细节；需要写代数 fencing 时改用 SubscribeWithLifecycle。
// Subscribe 以无分区生命周期钩子的方式订阅消息总线，按分区键保序回调 handler。
func (b *EventBus) Subscribe(ctx context.Context, handler func(ctx context.Context, partitionKey string, batch []domain.Message) error) error {
	return b.SubscribeWithLifecycle(ctx, domain.PartitionLifecycleHooks{}, func(ctx context.Context, _ int32, partitionKey string, batch []domain.Message) error {
		return handler(ctx, partitionKey, batch)
	})
}

// 首个消费周期同步创建以便立即暴露配置错误；后续周期在后台以 RetryInitial 退避重建，
// 而批次内处理的指数退避上限由 RetryMax 约束。
// SubscribeWithLifecycle 启动带分区分配/撤销/丢失回调的消费者循环；
// 当单个消费周期因围栏错误或异常退出且上下文未取消时，自动退避并重建消费周期重新加入消费者组。
func (b *EventBus) SubscribeWithLifecycle(
	ctx context.Context,
	hooks domain.PartitionLifecycleHooks,
	handler func(ctx context.Context, partition int32, partitionKey string, batch []domain.Message) error,
) error {
	return b.subscribeInternal(ctx, hooks, nil, handler)
}

// SubscribeWithGroupBatch 启动支持跨会话组提交的消费者循环：同分区内多个互不相交的会话会按组批量提交，
// 失败时自动回退到单会话回调以保持精确的写代数围栏与重试隔离。
func (b *EventBus) SubscribeWithGroupBatch(
	ctx context.Context,
	hooks domain.PartitionLifecycleHooks,
	groupHandler func(ctx context.Context, partition int32, groups []domain.PartitionConvBatch) error,
	singleHandler func(ctx context.Context, partition int32, partitionKey string, batch []domain.Message) error,
) error {
	return b.subscribeInternal(ctx, hooks, groupHandler, singleHandler)
}

func (b *EventBus) subscribeInternal(
	ctx context.Context,
	hooks domain.PartitionLifecycleHooks,
	groupHandler func(ctx context.Context, partition int32, groups []domain.PartitionConvBatch) error,
	handler func(ctx context.Context, partition int32, partitionKey string, batch []domain.Message) error,
) error {
	// 将调用方 ctx 与总线全局 b.ctx 联动，任一方取消均终止消费循环
	runCtx, cancel := context.WithCancel(ctx)
	stopCancel := context.AfterFunc(b.ctx, cancel)
	newCycle := func() (*consumerCycle, error) {
		return b.newConsumerCycle(runCtx, hooks, groupHandler, handler)
	}
	// 同步创建首个消费周期，确保配置/连接错误能立即返回给调用方
	cycle, err := newCycle()
	if err != nil {
		stopCancel()
		cancel()
		return err
	}

	b.wg.Go(func() {
		defer cancel()
		defer stopCancel()
		for {
			if cycle != nil {
				cycle.run(b.cfg)
			}
			if runCtx.Err() != nil {
				return
			}
			// 消费周期异常终止（如写代数围栏失效需重新加入组）：短暂退避后重建客户端重新消费
			timer := time.NewTimer(b.cfg.RetryInitial)
			select {
			case <-runCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			var err error
			cycle, err = newCycle()
			if err != nil {
				log.Printf("kafkabus: restart consumer: %v", err)
			}
		}
	})
	return nil
}

// 抽成接口是为了让 consumerCycle 可在单测中替换客户端，验证位点提交与重平衡回调的先后顺序。
// cycleClient 抽象 franz-go 消费者客户端的核心方法，便于测试替身与生命周期管理。
type cycleClient interface {
	// PollRecords 拉取最多指定条数的 Kafka 消息记录。
	PollRecords(context.Context, int) kgo.Fetches
	// CommitRecords 将指定记录对应的下一个待消费偏移量提交至 Broker。
	CommitRecords(context.Context, ...*kgo.Record) error
	// PauseFetchPartitions 暂停指定 Topic 分区的拉取（用于单分区串行处理流控）。
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	// ResumeFetchPartitions 恢复指定 Topic 分区的拉取（在位点提交成功后调用）。
	ResumeFetchPartitions(map[string][]int32)
	// AllowRebalance 释放 Poll 期间持有的 Rebalance 阻塞锁，允许组重平衡推进。
	AllowRebalance()
	// CloseAllowingRebalance 解除 Rebalance 阻塞并优雅关闭客户端。
	CloseAllowingRebalance()
}

// handler 在独立协程执行，任何分区状态的读写都必须持 mu；处理完成后还要核对分区仍归本周期所有，
// 防止撤销后的迟到结果写脏新分配的状态。
// consumerCycle 表示单次消费者客户端生命周期，管理当前分配到的各分区状态、异步处理与连续位点提交。
type consumerCycle struct {
	slots        chan struct{}
	client       cycleClient                                                  // 底层 Kafka 消费者客户端
	ctx          context.Context                                              // 本消费周期上下文（遇不可恢复围栏错误时主动取消触发重入组）
	cancel       context.CancelFunc                                           // 终止本消费周期的取消函数
	groupHandler func(context.Context, int32, []domain.PartitionConvBatch) error
	handler      func(context.Context, int32, string, []domain.Message) error // 业务批处理回调（入参含分区号、分区键与消息批次）

	mu    sync.Mutex                // 保护 parts 映射及其内部 partitionState 字段
	parts map[int32]*partitionState // 当前本消费者持有的分区号 -> 分区状态
	wg    sync.WaitGroup            // 等待所有正在执行的分区批处理协程退出
}

// DisableAutoCommit 把位点提交完全交给 commitProgress；BlockRebalanceOnPoll 只在派发与提交期间阻塞重平衡，
// 既保证分区表稳定，又不让长耗时 handler 饿死心跳。
// newConsumerCycle 创建一个新的消费者周期，禁用自动提交、开启 Poll 期间阻塞 Rebalance，并注册完整的分区生命周期回调。
func (b *EventBus) newConsumerCycle(ctx context.Context, hooks domain.PartitionLifecycleHooks,
	groupHandler func(context.Context, int32, []domain.PartitionConvBatch) error,
	handler func(context.Context, int32, string, []domain.Message) error,
) (*consumerCycle, error) {
	cycleCtx, cancel := context.WithCancel(ctx)
	c := &consumerCycle{
		ctx: cycleCtx, cancel: cancel, groupHandler: groupHandler, handler: handler,
		parts: make(map[int32]*partitionState),
	}
	if b.cfg.ConversationConcurrency > 0 {
		c.slots = make(chan struct{}, b.cfg.ConversationConcurrency)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(b.cfg.Brokers...),
		kgo.ConsumerGroup(b.cfg.ConsumerGroup),
		kgo.ConsumeTopics(b.cfg.Topic),
		kgo.DisableAutoCommit(),
		// 仅在单轮 Poll 分发与提交进度期间阻塞 Rebalance，避免长耗时处理饿死心跳，同时防止并发修改分区表
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(b.cfg.MaxWait),
		// 分区分配回调：初始化新分区的独立上下文、恢复拉取并通知上层清理/初始化分区围栏状态
		kgo.OnPartitionsAssigned(func(_ context.Context, cl *kgo.Client, assigned map[string][]int32) {
			parts := assigned[b.cfg.Topic]
			c.mu.Lock()
			for _, part := range parts {
				pCtx, pCancel := context.WithCancel(c.ctx)
				c.parts[part] = &partitionState{ctx: pCtx, cancel: pCancel}
			}
			c.mu.Unlock()
			if len(parts) > 0 {
				cl.ResumeFetchPartitions(map[string][]int32{b.cfg.Topic: parts})
				if hooks.OnAssigned != nil {
					hooks.OnAssigned(parts)
				}
			}
		}),
		// 分区优雅撤销回调：取消对应分区处理上下文、摘除分区状态、通知上层失效写代数，并同步提交已完成的最高连续位点
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
			parts := revoked[b.cfg.Topic]
			if len(parts) == 0 {
				return
			}
			progress := c.removePartitions(parts)
			if hooks.OnRevoked != nil {
				hooks.OnRevoked(ctx, parts)
			}
			if len(progress) > 0 {
				commitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				if err := cl.CommitRecords(commitCtx, progress...); err != nil {
					log.Printf("kafkabus: commit revoked partitions: %v", err)
				}
			}
		}),
		// 分区异常丢失回调（如会话超时）：直接取消上下文并移除状态、通知上层，不再尝试提交位点（已失去所有权）
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			parts := lost[b.cfg.Topic]
			c.removePartitions(parts)
			if len(parts) > 0 && hooks.OnLost != nil {
				hooks.OnLost(parts)
			}
		}),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("kafkabus: init consumer: %w", err)
	}
	c.client = client
	return c, nil
}

// 收集 lastGood 是为了让 Revoked 回调还能提交已处理进度；Lost 场景则直接丢弃这些进度，不再提交。
// removePartitions 在持锁状态下取消并移除指定分区，收集这些分区尚未提交的最高连续已完成记录。
func (c *consumerCycle) removePartitions(parts []int32) []*kgo.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	var progress []*kgo.Record
	for _, part := range parts {
		if st := c.parts[part]; st != nil {
			st.cancel()
			if st.lastGood != nil {
				progress = append(progress, st.lastGood)
			}
			delete(c.parts, part)
		}
	}
	return progress
}

// 每轮 Poll 后先派发批次、再统一提交各分区进度、最后 AllowRebalance 放行组重平衡；
// 三步顺序不可颠倒，否则分区状态与位点会不一致。
// run 执行当前消费周期的主循环：拉取批次 -> 按分区派发处理 -> 提交已完成进度 -> 放行 Rebalance。
func (c *consumerCycle) run(cfg Config) {
	defer func() {
		c.cancel()
		c.client.CloseAllowingRebalance()
		c.wg.Wait()
	}()
	for c.ctx.Err() == nil {
		pollCtx, cancel := context.WithTimeout(c.ctx, cfg.MaxWait)
		fetches := c.client.PollRecords(pollCtx, cfg.MaxBatch)
		cancel()
		if c.ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}

		fetches.EachPartition(func(part kgo.FetchTopicPartition) {
			if len(part.Records) > 0 {
				c.startPartitionBatch(cfg, part)
			}
		})
		c.commitProgress(cfg.Topic)
		c.client.AllowRebalance()
	}
}

// 这是背压的落点：busy 标记防止同分区并发处理，PauseFetchPartitions 暂停拉取直到位点提交成功。
// startPartitionBatch 为单个分区启动异步批处理：
// 立即暂停该分区拉取（保证同分区严格串行不乱序），处理完成后记录最高连续成功位点，若中途失败则取消本周期触发重入组。
func (c *consumerCycle) startPartitionBatch(cfg Config, part kgo.FetchTopicPartition) {
	c.mu.Lock()
	st := c.parts[part.Partition]
	if st == nil || st.busy || st.lastGood != nil {
		c.mu.Unlock()
		// 收到无法归属当前分区的意外批次（如前一批尚未提交或分区已变更），立即取消周期从 Broker 已提交位点重新加入消费组
		log.Printf("kafkabus: unexpected fetch for partition %d; rejoining consumer group", part.Partition)
		c.cancel()
		return
	}
	st.busy = true
	// 暂停该分区后续拉取，直至本批次处理并提交位点后再恢复，确保单分区内同一时刻仅有一个在途批次
	c.client.PauseFetchPartitions(map[string][]int32{part.Topic: {part.Partition}})
	c.mu.Unlock()

	c.wg.Go(func() {
		var gh func(context.Context, []domain.PartitionConvBatch) error
		if c.groupHandler != nil {
			gh = func(ctx context.Context, groups []domain.PartitionConvBatch) error {
				return c.groupHandler(ctx, part.Partition, groups)
			}
		}
		lastOK, err := processPartitionRecordsWithGroup(st.ctx, part.Records, cfg.RetryInitial, cfg.RetryMax, c.slots, gh,
			func(ctx context.Context, key string, batch []domain.Message) error {
				return c.handler(ctx, part.Partition, key, batch)
			})
		c.mu.Lock()
		defer c.mu.Unlock()
		// 若处理期间该分区已被撤销/替换或上下文已取消，直接丢弃结果，避免污染新分配状态
		if c.parts[part.Partition] != st || st.ctx.Err() != nil {
			return
		}
		st.lastGood, st.busy = lastOK, false
		if err != nil {
			// 绝不跳过失败后缀继续拉取后续批次；取消本周期让新消费者从已提交位点重放并重新申请写代数
			log.Printf("kafkabus: partition %d stopped before completing its batch: %v", part.Partition, err)
			c.cancel()
		}
	})
}

// 顺序为“先提交、后清标记、再恢复拉取”；提交失败时保留 lastGood 供下次重试，从而维持 at-least-once。
// commitProgress 收集各分区已就绪的最高连续成功记录并提交至 Kafka；提交成功后清空标记并恢复对应分区的拉取。
func (c *consumerCycle) commitProgress(topic string) {
	c.mu.Lock()
	var records []*kgo.Record
	for _, st := range c.parts {
		if st.lastGood != nil {
			records = append(records, st.lastGood)
		}
	}
	c.mu.Unlock()
	if len(records) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()
	if err := c.client.CommitRecords(ctx, records...); err != nil {
		if c.ctx.Err() == nil {
			log.Printf("kafkabus: commit offsets: %v", err)
		}
		return
	}
	// 仅清理仍指向本次已提交记录的分区状态，随后恢复这些分区的拉取
	c.mu.Lock()
	var completed []int32
	for _, record := range records {
		if st := c.parts[record.Partition]; st != nil && st.lastGood == record {
			st.lastGood = nil
			completed = append(completed, record.Partition)
		}
	}
	c.mu.Unlock()
	if len(completed) > 0 {
		c.client.ResumeFetchPartitions(map[string][]int32{topic: completed})
	}
}

// 导出版本供测试与需要手动推进批次的调用方使用，生产消费路径调用的是带错误返回的私有版本。
// ProcessPartitionRecords 按单分区严格保序分批执行 handler：
//   - 遇到普通瞬时网络/存储抖动原地指数退避重试；
//   - 遇到 ErrStaleWriterEpoch 或 ErrPartitionOwnershipLost 立即视为终止当前消费生命周期的围栏错误，停止重试且绝不越过失败批次提交更高位点！
func ProcessPartitionRecords(
	ctx context.Context,
	records []*kgo.Record,
	retryInitial, retryMax time.Duration,
	handler func(ctx context.Context, partitionKey string, batch []domain.Message) error,
) *kgo.Record {
	last, _ := processPartitionRecordsWithGroup(ctx, records, retryInitial, retryMax, nil, nil, handler)
	return last
}

func processPartitionRecords(
	ctx context.Context,
	records []*kgo.Record,
	retryInitial, retryMax time.Duration,
	slots chan struct{},
	handler func(context.Context, string, []domain.Message) error,
) (*kgo.Record, error) {
	return processPartitionRecordsWithGroup(ctx, records, retryInitial, retryMax, slots, nil, handler)
}

// 每个分区只允许一个在途批次。同键记录合并为一个有序任务，只有不同键可以并行。
// 所有任务退出后由调用方统一计算连续完成的前缀，避免跨过未处理的记录。
func processPartitionRecordsWithGroup(
	ctx context.Context,
	records []*kgo.Record,
	retryInitial, retryMax time.Duration,
	slots chan struct{},
	groupHandler func(context.Context, []domain.PartitionConvBatch) error,
	handler func(context.Context, string, []domain.Message) error,
) (*kgo.Record, error) {
	if len(records) == 0 {
		return nil, nil
	}
	if retryInitial <= 0 {
		retryInitial = 20 * time.Millisecond
	}
	if retryMax <= 0 {
		retryMax = 500 * time.Millisecond
	}

	// convGroup 聚合同一分区批次内属于同一个会话键的消息及其原始 Kafka 记录
	type convGroup struct {
		done bool
		key  string           // 规范分区键（"<app_id>|<conv_id>"）
		msgs []domain.Message // 反序列化后的领域消息切片（保持分区内原始顺序）
		recs []*kgo.Record    // 对应的原始 Kafka 记录切片（用于标记完成位点）
	}
	var groups []*convGroup
	byKey := make(map[string]*convGroup)
	completedRec := make(map[*kgo.Record]bool, len(records))

	// 1. 解析记录并按首次出现顺序聚合为会话分组；无法反序列化的毒丸消息直接跳过并标为已完成
	for _, r := range records {
		var msg domain.Message
		if err := json.Unmarshal(r.Value, &msg); err != nil {
			log.Printf("kafkabus: ignoring malformed record at partition %d offset %d: %v", r.Partition, r.Offset, err)
			completedRec[r] = true
			continue
		}
		k := string(r.Key)
		if k == "" {
			k = domain.ScopedConvID(msg.AppID, msg.ConvID)
		}
		g, exists := byKey[k]
		if !exists {
			g = &convGroup{key: k}
			byKey[k] = g
			groups = append(groups, g)
		}
		g.msgs = append(g.msgs, msg)
		g.recs = append(g.recs, r)
	}

	// 2. 并发许可仅覆盖实际处理，退避重试不会占住其他分区的许可。
	work, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	run := func(g *convGroup) {
		backoff := retryInitial
		for {
			if slots != nil {
				select {
				case slots <- struct{}{}:
				case <-work.Done():
					return
				}
			}
			if work.Err() != nil {
				if slots != nil {
					<-slots
				}
				return
			}
			// 每次重试传递独立切片副本，防止 handler 内部原地修改影响后续重试
			cp := make([]domain.Message, len(g.msgs))
			copy(cp, g.msgs)
			err := handler(work, g.key, cp)
			// 失去写代数围栏或分区所有权：立即终止当前消费周期，绝不原地重试反抢代数！
			if errors.Is(err, domain.ErrStaleWriterEpoch) || errors.Is(err, domain.ErrPartitionOwnershipLost) {
				cancel(err)
			}
			if slots != nil {
				<-slots
			}
			if err == nil {
				g.done = true
				return
			}
			select {
			case <-work.Done():
				return
			case <-time.After(backoff):
				backoff *= 2
				if backoff > retryMax {
					backoff = retryMax
				}
			}
		}
	}

	runChunk := func(chunk []*convGroup) {
		if len(chunk) == 1 || groupHandler == nil {
			for _, g := range chunk {
				if work.Err() != nil {
					return
				}
				run(g)
			}
			return
		}
		if slots != nil {
			select {
			case slots <- struct{}{}:
			case <-work.Done():
				return
			}
		}
		if work.Err() != nil {
			if slots != nil {
				<-slots
			}
			return
		}
		batches := make([]domain.PartitionConvBatch, len(chunk))
		for i, g := range chunk {
			cp := make([]domain.Message, len(g.msgs))
			copy(cp, g.msgs)
			batches[i] = domain.PartitionConvBatch{PartitionKey: g.key, Msgs: cp}
		}
		err := groupHandler(work, batches)
		if slots != nil {
			<-slots
		}
		if err == nil {
			for _, g := range chunk {
				g.done = true
			}
			return
		}
		// 组提交遇到围栏失效、公会命令或瞬时异常时回退到单会话处理，保证错误精确隔离且不跳过任何失败记录。
		for _, g := range chunk {
			if work.Err() != nil {
				return
			}
			run(g)
		}
	}

	// 将同分区不同会话按固定规模切块进行跨会话组提交，同时受全局并发许可控制。
	const maxGroupCommitConvs = 64
	if groupHandler != nil && len(groups) > 1 {
		var chunks [][]*convGroup
		for i := 0; i < len(groups); i += maxGroupCommitConvs {
			end := min(i+maxGroupCommitConvs, len(groups))
			chunks = append(chunks, groups[i:end])
		}
		workers := min(len(chunks), max(1, cap(slots)))
		if workers == 1 {
			for _, ch := range chunks {
				if work.Err() != nil {
					break
				}
				runChunk(ch)
			}
		} else {
			queue := make(chan []*convGroup, len(chunks))
			for _, ch := range chunks {
				queue <- ch
			}
			close(queue)
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for ch := range queue {
						if work.Err() != nil {
							return
						}
						runChunk(ch)
					}
				})
			}
			wg.Wait()
		}
	} else {
		// 单个任务只归一个协程所有。限制调度协程数量，避免按消息数量启动协程。
		workers := min(len(groups), max(1, cap(slots)))
		if workers == 1 {
			for _, g := range groups {
				if work.Err() != nil {
					break
				}
				run(g)
			}
		} else if workers > 1 {
			queue := make(chan *convGroup, len(groups))
			for _, g := range groups {
				queue <- g
			}
			close(queue)
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for g := range queue {
						if work.Err() != nil {
							return
						}
						run(g)
					}
				})
			}
			wg.Wait()
		}
	}
	for _, g := range groups {
		if g.done {
			for _, r := range g.recs {
				completedRec[r] = true
			}
		}
	}
	// 3. 按原始分区偏移量顺序扫描，仅推进到第一个未完成记录之前，严格保证绝不跨洞提交 offset
	var highestContiguous *kgo.Record
	for _, r := range records {
		if !completedRec[r] {
			break
		}
		highestContiguous = r
	}
	return highestContiguous, context.Cause(work)
}

// 停止顺序保证在途批处理有机会完成提交：先取消总线上下文，等 wg 中分区协程退出，最后关闭生产者。
// Stop 停止所有后台消费循环、等待在途批处理退出，并关闭 Kafka 生产者客户端。
func (b *EventBus) Stop() {
	b.cancel()
	b.wg.Wait()
	if b.producer != nil {
		b.producer.Close()
	}
}
