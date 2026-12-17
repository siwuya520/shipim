// Kafka 事件总线测试：覆盖真实多副本 topic 写入与生产模式单副本拒绝（需外部 Kafka 测试集群），
// 以及纯内存的分区键确定性与失败记录原地重试、连续前缀提交语义。
package kafkabus_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/kafkabus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestRealKafkaPublishesToDurableTopic 验证三副本 min.insync.replicas=2 的持久 topic 能以 acks=all 成功发布。
func TestRealKafkaPublishesToDurableTopic(t *testing.T) {
	endpoints := os.Getenv("SHIPIM_KAFKA_HA_TEST_BROKERS")
	if endpoints == "" {
		t.Skip("requires an isolated three-broker Kafka test cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	brokers := strings.Split(endpoints, ",")
	topic := "shipim.durability-quorum-test"
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	minISR, cleanElection := "2", "false"
	settings := map[string]*string{"min.insync.replicas": &minISR, "unclean.leader.election.enable": &cleanElection}
	outcome, err := kadm.NewClient(admin).CreateTopics(ctx, 1, 3, settings, topic)
	if err != nil {
		t.Fatal(err)
	}
	if result, ok := outcome[topic]; !ok || (result.Err != nil && !errors.Is(result.Err, kerr.TopicAlreadyExists)) {
		t.Fatalf("create replicated topic: %+v", outcome)
	}
	var bus *kafkabus.EventBus
	for {
		bus, err = kafkabus.NewEventBus(ctx, kafkabus.Config{Brokers: brokers, Topic: topic, RequireDurableTopic: true})
		if !errors.Is(err, kerr.UnknownTopicOrPartition) || ctx.Err() != nil {
			break
		}
		// Topic creation is confirmed by the controller before every broker updates its metadata.
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Stop()
	if err := bus.Publish(ctx, "test|p:1:2", domain.Message{AppID: "test", ConvID: "p:1:2"}); err != nil {
		t.Fatalf("write with acks=all: %v", err)
	}
}

// TestRealKafkaRejectsSingleReplicaInProduction 验证生产模式显式拒绝单副本 topic，防止静默降级。
func TestRealKafkaRejectsSingleReplicaInProduction(t *testing.T) {
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("requires the isolated single-broker Kafka test stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := kafkabus.Config{
		Brokers:    strings.Split(os.Getenv("SHIPIM_KAFKA_BROKERS"), ","),
		Topic:      fmt.Sprintf("shipim.durability-test-%d", time.Now().UnixNano()),
		Partitions: 1,
	}
	dev, err := kafkabus.NewEventBus(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	dev.Stop()
	cfg.RequireDurableTopic = true
	production, err := kafkabus.NewEventBus(ctx, cfg)
	if production != nil {
		production.Stop()
	}
	if err == nil || (!strings.Contains(err.Error(), "min.insync.replicas") && !strings.Contains(err.Error(), "needs at least")) {
		t.Fatalf("production did not reject a single replica explicitly: %v", err)
	}
}

// TestKeyPartitionerHashesSameConvIDDeterministically 验证源码审查 P0：
// 同一 conv_id 的消息必须 100% 路由到同一分区，不同 conv_id 均匀分散到多个分区。
func TestKeyPartitionerHashesSameConvIDDeterministically(t *testing.T) {
	tp := kafkabus.NewKeyPartitioner().ForTopic("shipim.messages")
	const numPartitions = 8

	firstChoice := make(map[string]int)
	usedPartitions := make(map[int]bool)

	for round := 0; round < 20; round++ {
		for c := 0; c < 30; c++ {
			convID := fmt.Sprintf("p:%d:%d", 1000+c, 2000+c)
			rec := &kgo.Record{
				Topic: "shipim.messages",
				Key:   []byte(convID),
				Value: []byte("{}"),
			}
			part := tp.Partition(rec, numPartitions)
			if prev, exists := firstChoice[convID]; exists {
				if part != prev {
					t.Fatalf("convID %s changed partition from %d to %d!", convID, prev, part)
				}
			} else {
				firstChoice[convID] = part
				usedPartitions[part] = true
			}
		}
	}
	if len(usedPartitions) < 4 {
		t.Fatalf("expected keys to distribute across multiple partitions, only used %d/%d", len(usedPartitions), numPartitions)
	}
}

// TestProcessPartitionRecordsRetriesInPlaceAndNeverSkipsFailedOffset 验证源码审查 P0：
// 1) 首批写库瞬断失败时必须原地重试直到成功，绝不能跳过继续处理并提交更高 offset；
// 2) 若停机取消发生在后续批次失败期间，只允许返回前面连续成功的最大记录，绝不跨过失败记录提交 offset。
func TestProcessPartitionRecordsRetriesInPlaceAndNeverSkipsFailedOffset(t *testing.T) {
	makeRec := func(offset int64, convID string) *kgo.Record {
		raw, _ := json.Marshal(domain.Message{ServerMsgID: 100 + offset, ConvID: convID})
		return &kgo.Record{Topic: "shipim.messages", Partition: 0, Offset: offset, Key: []byte(convID), Value: raw}
	}

	// 场景 1：convA 前 2 次瞬断失败、第 3 次成功，随后 convB 成功 -> 全部重试收敛，可安全提交到 offset=1
	var convAAttempts atomic.Int32
	recs1 := []*kgo.Record{makeRec(0, "p:1:2"), makeRec(1, "p:3:4")}
	lastOK := kafkabus.ProcessPartitionRecords(context.Background(), recs1, 2*time.Millisecond, 10*time.Millisecond,
		func(_ context.Context, key string, _ []domain.Message) error {
			if key == "p:1:2" && convAAttempts.Add(1) <= 2 {
				return errors.New("transient mongo timeout")
			}
			return nil
		},
	)
	if lastOK == nil || lastOK.Offset != 1 || convAAttempts.Load() != 3 {
		t.Fatalf("expected retry convergence to offset=1 after 3 attempts, got lastOK=%v attempts=%d", lastOK, convAAttempts.Load())
	}

	// 场景 2：offset=0 成功，offset=1 持续失败直至 ctx 取消，即使后面还有 offset=2，也只允许提交到 offset=0！
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	recs2 := []*kgo.Record{makeRec(10, "p:ok:1"), makeRec(11, "p:fail:2"), makeRec(12, "p:ok:1")}
	lastPartial := kafkabus.ProcessPartitionRecords(ctx, recs2, 5*time.Millisecond, 10*time.Millisecond,
		func(_ context.Context, key string, _ []domain.Message) error {
			if key == "p:fail:2" {
				return errors.New("persistent db outage")
			}
			return nil
		},
	)
	// 注意：recs2[0] 与 recs2[2] 同属 "p:ok:1" 成功，但 recs2[1] ("p:fail:2") 未完成，连续前缀必须在 offset=10 截断！
	if lastPartial == nil || lastPartial.Offset != 10 {
		t.Fatalf("expected contiguous commit ceiling capped at offset=10 (never skipping failed offset=11), got %+v", lastPartial)
	}
}
