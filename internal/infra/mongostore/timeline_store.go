// Package mongostore 以 MongoDB 副本集事务为底座实现 domain.TimelineStore：按会话分桶持久化消息，
// 并在单个事务内统一完成发号、去重绑定、槽位 Write-Once 落桶与三水位推进。
//
// 分桶策略：每 100 条消息一个桶，bucket_idx=(seq-1)/100、槽位=(seq-1)%100，docID 为 "<app_id>|<conv_id>:<bucket_idx>"。
// 写热点永远集中在最新桶，历史桶写完即不可变，便于归档到冷存储；im_conv_heads 头部文档则始终热更新。
// 序号语义：会话内 seq 从 1 起连续递增，allocated_seq、written_max_seq、committed_seq 构成“已发号-已落桶-已可读”漏斗，
// 事务提交后短暂存在的空洞由 SkipRanges 显式封口，绝不回退已分配序号。
// 三水位：allocated_seq 是已分配最高号；committed_seq(readable_seq) 是从 committed_seq+1 起连续存在消息或跳号区间的最高水位；
// projected_seq 是已完成摘要投影的连续水位，由后台补偿器推进且绝不触碰 writer_epoch。
// 幂等设计：im_msg_index 以 (app_id, conv_id, dedup_key) 唯一索引把 dedupKey 永久绑定到 (seq, serverMsgID)，
// 桶内槽位再用 $exists:false 的 Write-Once 过滤，保证事务重放时既不双发号也不覆盖已落库消息（含撤回状态）。
// 选型理由：payload、AtUserIDs、SkipRanges、ProjectionDueAt 等字段用 omitempty 实现灵活 schema，无需改表；
// 单桶聚合 100 条消息为大文档，减少文档数量与索引开销；按 bucket_idx 单调顺序写降低随机 IO；
// 多文档事务把发号、绑定、落桶、水位推进原子化。
package mongostore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

// 四个集合各司其职：im_msg_buckets 存消息槽位大文档，im_conv_heads 存会话头三水位与写围栏，
// im_msg_index 存去重绑定，im_recall_outbox 存待异步投递的撤回补偿事件。
const (
	bucketsCollection  = "im_msg_buckets"
	headsCollection    = "im_conv_heads"
	msgIndexCollection = "im_msg_index"
	recallsCollection  = "im_recall_outbox"
)

// storedMsg 是消息在时间线桶内的落库形态，字段与 domain.Message 一一对应但只保留持久化所需部分。
type storedMsg struct {
	GuildVersion uint64           `bson:"guild_version,omitempty"`
	HotPush      bool             `bson:"hot_push,omitempty"`
	ServerMsgID  int64            `bson:"server_msg_id"`         // 服务端消息 ID，全局唯一，作为消息逻辑主键
	ClientMsgID  string           `bson:"client_msg_id"`         // 客户端生成的幂等标识
	AppID        string           `bson:"app_id"`                // 租户应用 ID
	ConvID       string           `bson:"conv_id"`               // 会话 ID
	ConvType     domain.ConvType  `bson:"conv_type"`             // 会话类型（单聊 / 群聊）
	Seq          int64            `bson:"seq"`                   // 会话内单调递增序号
	SenderID     uint64           `bson:"sender_id"`             // 发送者用户 ID
	ContentType  int32            `bson:"content_type"`          // 消息内容类型
	Payload      []byte           `bson:"payload"`               // 消息正文二进制负载
	Status       domain.MsgStatus `bson:"status"`                // 消息状态（正常 / 已撤回）
	CreatedAtMs  int64            `bson:"created_at_ms"`         // 创建时间（Unix 毫秒）
	AtUserIDs    []uint64         `bson:"at_user_ids,omitempty"` // @ 提及用户列表（可选，不提及则不落库）
}

// toStoredMsg 把领域消息转换为桶内 BSON 结构，由 CommitBatchTx、BatchAppendWithEpoch 写桶前调用，
// 保证存储层只接收可序列化的纯数据。
func toStoredMsg(m domain.Message) storedMsg {
	return storedMsg{
		GuildVersion: m.GuildVersion, HotPush: m.HotPush,
		ServerMsgID: m.ServerMsgID,
		ClientMsgID: m.ClientMsgID,
		AppID:       m.AppID,
		ConvID:      m.ConvID,
		ConvType:    m.ConvType,
		Seq:         m.Seq,
		SenderID:    m.SenderID,
		ContentType: m.ContentType,
		Payload:     m.Payload,
		Status:      m.Status,
		CreatedAtMs: m.CreatedAtMs,
		AtUserIDs:   m.AtUserIDs,
	}
}

// toDomain 把桶内 BSON 结构还原为领域消息，由 ReadRange、ListPendingRecalls 读取后调用，
// 是存储结构与领域模型之间唯一的反向转换边界。
func (s storedMsg) toDomain() domain.Message {
	return domain.Message{
		GuildVersion: s.GuildVersion, HotPush: s.HotPush,
		ServerMsgID: s.ServerMsgID,
		ClientMsgID: s.ClientMsgID,
		AppID:       s.AppID,
		ConvID:      s.ConvID,
		ConvType:    s.ConvType,
		Seq:         s.Seq,
		SenderID:    s.SenderID,
		ContentType: s.ContentType,
		Payload:     s.Payload,
		Status:      s.Status,
		CreatedAtMs: s.CreatedAtMs,
		AtUserIDs:   s.AtUserIDs,
	}
}

// bucketDocRead 是桶文档的最小读取投影，只取读路径需要的 _id、app_id、conv_id、bucket_idx、msgs，
// 避免把 min_seq、max_seq 等写路径字段拉回内存，被 ReadRange 与 loadExistingSlotSeqs 使用。
type bucketDocRead struct {
	ID        string               `bson:"_id"`        // 桶文档复合主键 "<app_id>|<conv_id>:<bucket_idx>"
	AppID     string               `bson:"app_id"`     // 租户应用 ID
	ConvID    string               `bson:"conv_id"`    // 会话 ID
	BucketIdx int64                `bson:"bucket_idx"` // 桶编号，与槽位下标一起反推 seq
	Msgs      map[string]storedMsg `bson:"msgs"`       // 槽位号字符串 -> 消息 BSON 的映射
}

// msgIndexDoc 是去重绑定表文档：dedupKey 首次写入即永久绑定 (seq, serverMsgID)，后续重放只读不写，
// 把“是否重复”的判断收敛到唯一索引上，被 CommitBatchTx、BindMsgBindings 使用。
type msgIndexDoc struct {
	ID          string `bson:"_id"`           // "<app_id>|<conv_id>|<dedup_key>"
	AppID       string `bson:"app_id"`        // 租户应用 ID
	ConvID      string `bson:"conv_id"`       // 会话 ID
	DedupKey    string `bson:"dedup_key"`     // 业务去重键（规范化后的 clientMsgID 等）
	ServerMsgID int64  `bson:"server_msg_id"` // 绑定到的服务端消息 ID
	Seq         int64  `bson:"seq"`           // 绑定到的会话内序号
	Written     bool   `bson:"written"`       // 是否已成功写入时间线槽位
	CreatedAt   int64  `bson:"created_at"`    // 绑定创建时间（Unix 秒）
}

// TimelineStore 基于 MongoDB 副本集多文档事务实现统一发号、逻辑绑定、100 条分桶存储与三水位管理：
//   - 启动时强制核验副本集/分片集群事务能力，禁止 Standalone 非事务降级；
//   - 事务内对 `im_conv_heads` 执行条件修改（`$inc: {write_version: 1}`），与并发 `ClaimWriterEpoch` 形成真实文档级写冲突；
//   - 支持 `TransientTransactionError` 与 `UnknownTransactionCommitResult` 安全重试（重试时重查绑定表，绝不双发号，回调内零外部副作用）。
type TimelineStore struct {
	client   *mongo.Client     // MongoDB 客户端，内部连接池并发安全，供所有方法复用
	db       *mongo.Database   // 目标数据库句柄
	buckets  *mongo.Collection // 消息桶集合，槽位 Write-Once 保证幂等
	heads    *mongo.Collection // 会话头集合，事务内条件修改形成真实写冲突
	msgIndex *mongo.Collection // 去重绑定集合，唯一索引兜底幂等
	recalls  *mongo.Collection // 撤回补偿 outbox 集合
}

// NewTimelineStore 连接 MongoDB、Ping 探活并强制校验副本集事务能力，然后建索引并返回存储实例；
// 由进程启动装配层调用，任何 Standalone 都会在这里被拒绝，避免上线后事务静默降级。
func NewTimelineStore(ctx context.Context, uri, dbName string) (*TimelineStore, error) {
	if dbName == "" {
		dbName = "shipim"
	}
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	db := client.Database(dbName)
	if err := verifyTransactionsSupported(ctx, db); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	s := &TimelineStore{
		client:   client,
		db:       db,
		buckets:  db.Collection(bucketsCollection),
		heads:    db.Collection(headsCollection),
		msgIndex: db.Collection(msgIndexCollection),
		recalls:  db.Collection(recallsCollection),
	}
	if err := s.ensureIndexes(ctx); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	return s, nil
}

// CheckTopologySupportsTransactions 校验 MongoDB hello/isMaster 拓扑字段，强制拒绝 Standalone 非事务单节点降级。
func CheckTopologySupportsTransactions(setName, msg string) error {
	if setName == "" && msg != "isdbgrid" {
		return domain.ErrTransactionsUnsupported
	}
	return nil
}

// verifyTransactionsSupported 检测拓扑是否为支持多文档事务的副本集或 mongos 路由，Standalone 直接报错拒绝启动。
func verifyTransactionsSupported(ctx context.Context, db *mongo.Database) error {
	var hello struct {
		SetName                string `bson:"setName"`
		Msg                    string `bson:"msg"`
		LogicalSessionTimeoutM *int   `bson:"logicalSessionTimeoutMinutes"`
	}
	err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		err = db.RunCommand(ctx, bson.D{{Key: "ismaster", Value: 1}}).Decode(&hello)
	}
	if err != nil {
		return fmt.Errorf("mongodb topology check failed: %w", err)
	}
	return CheckTopologySupportsTransactions(hello.SetName, hello.Msg)
}

// ensureIndexes 幂等创建索引并回填旧数据的待投影标记；仅在 NewTimelineStore 启动时调用一次，
// 索引是查询形状与幂等约束的物理保证。
func (s *TimelineStore) ensureIndexes(ctx context.Context) error {
	// 会话头唯一索引服务 GetConvHeadMeta / BatchGetConvHeadMetas 的点查与 upsert 定位。
	_, err := s.heads.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "app_id", Value: 1}, {Key: "conv_id", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		// pending_projection 部分索引只覆盖 projection_due_at>0 的待投影会话，供 ListUnprojectedConvs 按到期时间扫描，
		// 避免扫描全网会话头。
		{
			Keys: bson.D{{Key: "projection_due_at", Value: 1}, {Key: "_id", Value: 1}},
			Options: options.Index().SetName("pending_projection").SetPartialFilterExpression(
				bson.M{"projection_due_at": bson.M{"$gt": int64(0)}}),
		},
	})
	if err != nil {
		return err
	}
	// 旧版会话头只有两个水位，先把 projected_seq<committed_seq 的历史会话种上待投影标记，
	// 让索引投影器能发现它们；并发的新写入者会自行设置标记。
	if _, err := s.heads.UpdateMany(ctx, bson.M{
		"projection_due_at": bson.M{"$exists": false},
		"$expr":             bson.M{"$lt": bson.A{bson.M{"$ifNull": bson.A{"$projected_seq", int64(0)}}, "$committed_seq"}},
	}, mongo.Pipeline{{{Key: "$set", Value: bson.M{
		"projection_due_at": time.Now().UnixMilli(),
		"projected_seq":     bson.M{"$ifNull": bson.A{"$projected_seq", int64(0)}},
	}}}}); err != nil {
		return err
	}

	// 去重绑定唯一索引保证 dedupKey 只绑定一次；(app_id,conv_id,seq) 服务 loadBoundSeqSet 的区间占用校验。
	_, err = s.msgIndex.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "app_id", Value: 1}, {Key: "conv_id", Value: 1}, {Key: "dedup_key", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "app_id", Value: 1}, {Key: "conv_id", Value: 1}, {Key: "seq", Value: 1}},
		},
	})
	if err != nil {
		return err
	}
	// 桶唯一索引服务 ReadRange 的桶区间查询，并让并发建桶的 upsert 只有一个成功。
	_, err = s.buckets.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "app_id", Value: 1}, {Key: "conv_id", Value: 1}, {Key: "bucket_idx", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	if err != nil {
		return err
	}
	// 撤回 outbox 按需建集合，错误码 48(NamespaceExists) 表示已存在，直接视为成功。
	err = s.db.CreateCollection(ctx, recallsCollection)
	var commandErr mongo.CommandError
	if errors.As(err, &commandErr) && commandErr.Code == 48 {
		return nil
	}
	return err
}

// Close 断开 MongoDB 客户端，由进程退出时调用，释放连接池与后台监控协程。
func (s *TimelineStore) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

// BucketCount 统计桶文档总数，供运维观测与分桶压缩效果核对，不参与业务读写路径。
func (s *TimelineStore) BucketCount(ctx context.Context) (int64, error) {
	return s.buckets.CountDocuments(ctx, bson.M{})
}

// msgIndexDocID 生成去重绑定文档主键 "<app_id>|<conv_id>|<dedup_key>"；由所有绑定读写路径共用，
// 保证同一逻辑键始终定位同一文档。
func msgIndexDocID(ck domain.ConvKey, dedupKey string) string {
	return ck.String() + "|" + dedupKey
}

// runInTxn 执行标准 MongoDB 副本集事务（内置 TransientTransactionError 与 UnknownTransactionCommitResult 重试；严禁在 fn 内执行外部副作用）。
func (s *TimelineStore) runInTxn(ctx context.Context, fn func(sc mongo.SessionContext) error) error {
	sess, err := s.client.StartSession()
	if err != nil {
		return err
	}
	defer sess.EndSession(ctx)

	// Snapshot 读保证事务内多次读一致，Majority 写保证提交对多数派可见，和发号幂等形成闭环。
	txnOpts := options.Transaction().
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority())

	backoff := 10 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err := sess.StartTransaction(txnOpts); err != nil {
			return err
		}
		fnErr := mongo.WithSession(ctx, sess, func(sc mongo.SessionContext) error {
			return fn(sc)
		})
		if fnErr != nil {
			_ = sess.AbortTransaction(ctx)
			if errors.Is(fnErr, domain.ErrStaleWriterEpoch) {
				return domain.ErrStaleWriterEpoch
			}
			if hasErrorLabel(fnErr, "TransientTransactionError") && ctx.Err() == nil {
				time.Sleep(backoff)
				if backoff < 100*time.Millisecond {
					backoff *= 2
				}
				continue
			}
			return fnErr
		}

		// 提交阶段专门处理 UnknownTransactionCommitResult 与 TransientTransactionError
		restartFullTxn := false
		// 提交结果未知时只能重试提交而非重放回调，避免重复发号；TransientTransactionError 才重启整个事务。
		for commitAttempt := 0; commitAttempt < 5; commitAttempt++ {
			cErr := sess.CommitTransaction(ctx)
			if cErr == nil {
				return nil
			}
			if hasErrorLabel(cErr, "UnknownTransactionCommitResult") && ctx.Err() == nil {
				time.Sleep(backoff)
				continue
			}
			if hasErrorLabel(cErr, "TransientTransactionError") && ctx.Err() == nil {
				restartFullTxn = true
				break
			}
			return cErr
		}
		if !restartFullTxn {
			return errors.New("mongodb commit retries exhausted")
		}
		time.Sleep(backoff)
		if backoff < 100*time.Millisecond {
			backoff *= 2
		}
	}
	return errors.New("mongodb transaction retries exhausted")
}

// hasErrorLabel 判断错误是否带 MongoDB 可重试标签，仅被 runInTxn 在重试决策中使用。
func hasErrorLabel(err error, label string) bool {
	var labeled mongo.LabeledError
	if errors.As(err, &labeled) {
		return labeled.HasErrorLabel(label)
	}
	return false
}

// lockAndFenceHeadTx 在事务中对 im_conv_heads 执行带 writer_epoch 条件的 FindOneAndUpdate（$inc write_version），
// 取得目标会话头的真实文档写锁，确保与并发 ClaimWriterEpoch 产生写冲突。
func (s *TimelineStore) lockAndFenceHeadTx(sc mongo.SessionContext, ck domain.ConvKey, writerEpoch uint64) (ConvHeadDocument, error) {
	sk := ck.String()
	now := time.Now().Unix()
	var head ConvHeadDocument

	if writerEpoch > 0 {
		err := s.heads.FindOneAndUpdate(sc,
			bson.M{"_id": sk, "writer_epoch": writerEpoch},
			bson.M{
				"$inc": bson.M{"write_version": uint64(1)},
				"$set": bson.M{"updated_at": now},
			},
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		).Decode(&head)
		if errors.Is(err, mongo.ErrNoDocuments) || mongo.IsDuplicateKeyError(err) {
			return ConvHeadDocument{}, domain.ErrStaleWriterEpoch
		}
		if err != nil {
			return ConvHeadDocument{}, err
		}
	} else {
		// writerEpoch==0 只给尚未开启写代数的测试/兼容会话使用，通过 $or 限定 epoch 不存在或为 0，防止抢线上会话。
		// writerEpoch == 0 仅允许尚未开启写代数的测试会话修改
		err := s.heads.FindOneAndUpdate(sc,
			bson.M{
				"_id": sk,
				"$or": bson.A{
					bson.M{"writer_epoch": bson.M{"$exists": false}},
					bson.M{"writer_epoch": uint64(0)},
				},
			},
			bson.M{
				"$inc": bson.M{"write_version": uint64(1)},
				"$set": bson.M{"updated_at": now},
				"$setOnInsert": bson.M{
					"app_id":          ck.AppID,
					"conv_id":         ck.ConvID,
					"allocated_seq":   int64(0),
					"committed_seq":   int64(0),
					"projected_seq":   int64(0),
					"written_max_seq": int64(0),
					"writer_epoch":    uint64(0),
				},
			},
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
		).Decode(&head)
		if errors.Is(err, mongo.ErrNoDocuments) || mongo.IsDuplicateKeyError(err) {
			return ConvHeadDocument{}, domain.ErrStaleWriterEpoch
		}
		if err != nil {
			return ConvHeadDocument{}, err
		}
	}

	// 修复水位倒挂：异常恢复后 written_max_seq 不得低于 committed_seq，allocated_seq 不得低于 written_max_seq，
	// 否则后续 computeNextReadable 会把可读水位判死。
	if head.WrittenMaxSeq < head.CommittedSeq {
		head.WrittenMaxSeq = head.CommittedSeq
	}
	if head.AllocatedSeq < head.WrittenMaxSeq {
		head.AllocatedSeq = head.WrittenMaxSeq
	}
	return head, nil
}

// CommitBatchTx 在单副本集事务内完成：
//  1. 校验 writer_epoch 并 $inc write_version 锁定会话头；
//  2. 批内去重 + 重查 im_msg_index 已绑定消息（应对提交结果未知重放）；
//  3. 为未绑定消息从 allocated_seq 连续发号并写入 im_msg_index；
//  4. 槽位 Write-Once 写入 im_msg_buckets（保护撤回状态）；
//  5. 推进连续可读水位 committed_seq（大群模式下同步写入会话级摘要并推进 projected_seq）。
func (s *TimelineStore) CommitBatchTx(ctx context.Context, req domain.CommitBatchReq) (domain.CommitBatchResult, error) {
	if len(req.Msgs) == 0 {
		return domain.CommitBatchResult{}, nil
	}
	ck := domain.NewConvKey(req.AppID, req.ConvID)
	sk := ck.String()

	var result domain.CommitBatchResult
	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		head, err := s.lockAndFenceHeadTx(sc, ck, req.WriterEpoch)
		if err != nil {
			return err
		}
		// 先快照旧水位，用于返回增量结果供上层判断是否需要触发投影。
		prevReadable := head.CommittedSeq
		prevProjected := head.ProjectedSeq

		// 1. 批内按稳定逻辑键去重
		unique := make([]domain.Message, 0, len(req.Msgs))
		seen := make(map[string]struct{}, len(req.Msgs))
		var dedupKeys []string
		for _, m := range req.Msgs {
			if m.GuildCommand != nil {
				return errors.New("guild command in message batch")
			}
			m.GuildVersion = head.Guild.MemberVersion
			m.HotPush = head.Guild.Hot
			m.AppID = ck.AppID
			m.ConvID = ck.ConvID
			dk := domain.MessageDedupKey(m)
			if dk != "" {
				if _, dup := seen[dk]; dup {
					continue
				}
				seen[dk] = struct{}{}
				dedupKeys = append(dedupKeys, dk)
			}
			unique = append(unique, m)
		}

		// 2. 在事务内重查已持久化绑定（保证 UnknownTransactionCommitResult 重试幂等，绝不重复发号）
		boundMap, err := s.lookupBindingsInternal(sc, ck, dedupKeys)
		if err != nil {
			return err
		}

		now := time.Now().Unix()
		var idxModels []mongo.WriteModel
		allocSeq := head.AllocatedSeq

		for i := range unique {
			m := &unique[i]
			dk := domain.MessageDedupKey(*m)
			if dk != "" {
				if existing, ok := boundMap[dk]; ok && existing.Seq > 0 {
					m.Seq = existing.Seq
					if existing.ServerMsgID > 0 {
						m.ServerMsgID = existing.ServerMsgID
					}
					if !existing.Written {
						idxModels = append(idxModels, mongo.NewUpdateOneModel().
							SetFilter(bson.M{"_id": msgIndexDocID(ck, dk)}).
							SetUpdate(bson.M{"$set": bson.M{"written": true}}))
					}
					continue
				}
			}
			// seq<=0 表示新消息，从 allocated_seq 顺序发号；seq>0 表示调用方（迁移/补偿）已给定序号，
			// 只在超过当前发号水位时抬高 allocated_seq，避免水位回退。
			if m.Seq <= 0 {
				allocSeq++
				m.Seq = allocSeq
			} else if m.Seq > allocSeq {
				allocSeq = m.Seq
			}
			if dk != "" {
				idxModels = append(idxModels, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": msgIndexDocID(ck, dk)}).
					SetUpdate(bson.M{
						"$set": bson.M{"written": true},
						"$setOnInsert": bson.M{
							"app_id":        ck.AppID,
							"conv_id":       ck.ConvID,
							"dedup_key":     dk,
							"server_msg_id": m.ServerMsgID,
							"seq":           m.Seq,
							"created_at":    now,
						},
					}).
					SetUpsert(true))
			}
		}

		// 按 seq 排序后再写桶，保证同一批次的槽位写入顺序稳定，便于事务内有序 BulkWrite。
		sort.SliceStable(unique, func(i, j int) bool {
			return unique[i].Seq < unique[j].Seq
		})

		// 3. 槽位 Write-Once 落桶
		bucketIdxs := make(map[string]int64)
		var slotModels []mongo.WriteModel
		batchSeqSet := make(map[int64]bool, len(unique))
		maxBatchSeq := head.WrittenMaxSeq

		for _, m := range unique {
			if m.Seq <= 0 {
				continue
			}
			batchSeqSet[m.Seq] = true
			if m.Seq > maxBatchSeq {
				maxBatchSeq = m.Seq
			}
			docID, bIdx, slot := BucketID(sk, m.Seq)
			bucketIdxs[docID] = bIdx
			slotKey := fmt.Sprintf("msgs.%d", slot)
			// Write-Once 核心：仅当槽位不存在时才 $set，因此重放事务不会覆盖已落库消息（尤其是已撤回状态）。
			// $min/$max 维护桶内可见区间，供读路径快速判断边界。
			slotModels = append(slotModels, mongo.NewUpdateOneModel().
				SetFilter(bson.M{
					"_id":   docID,
					slotKey: bson.M{"$exists": false},
				}).
				SetUpdate(bson.M{
					"$set": bson.M{slotKey: toStoredMsg(m)},
					"$min": bson.M{"min_seq": m.Seq},
					"$max": bson.M{"max_seq": m.Seq},
				}).
				SetUpsert(false))
		}

		// 先 upsert 建空桶再写槽位，放在同一个有序 BulkWrite 里减少往返且保证建桶先于写槽位。
		if len(slotModels) > 0 {
			initModels := make([]mongo.WriteModel, 0, len(bucketIdxs)+len(slotModels))
			for docID, bIdx := range bucketIdxs {
				initModels = append(initModels, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": docID}).
					SetUpdate(bson.M{
						"$setOnInsert": bson.M{
							"app_id":     ck.AppID,
							"conv_id":    ck.ConvID,
							"bucket_idx": bIdx,
						},
					}).
					SetUpsert(true))
			}
			initModels = append(initModels, slotModels...)
			if _, err := s.buckets.BulkWrite(sc, initModels, options.BulkWrite().SetOrdered(true)); err != nil {
				return err
			}
		}
		// 绑定表 upsert：$set written=true 标记已落桶，$setOnInsert 写入首次分配的 seq 与 serverMsgID。
		if len(idxModels) > 0 {
			if _, err := s.msgIndex.BulkWrite(sc, idxModels, options.BulkWrite().SetOrdered(true)); err != nil {
				return err
			}
		}

		// 发号水位与落桶水位以本次实际处理的最大 seq 更新，computeNextReadable 据此把连续可读水位推进到第一个空洞之前。
		head.AllocatedSeq = allocSeq
		head.WrittenMaxSeq = maxBatchSeq
		newReadable, prunedSkips, err := s.computeNextReadable(sc, sk, head, batchSeqSet)
		if err != nil {
			return err
		}
		head.CommittedSeq = newReadable
		head.SkipRanges = prunedSkips

		setFields := bson.M{
			"allocated_seq":   head.AllocatedSeq,
			"written_max_seq": head.WrittenMaxSeq,
			"skip_ranges":     head.SkipRanges,
			"updated_at":      now,
		}
		// 大群读扩散模式下把批次摘要写入会话头尾部字段，供会话列表快速展示；只在 UpdateHeadSummary 时执行。
		if req.DiffusionMode != 0 {
			setFields["diffusion_mode"] = req.DiffusionMode
		}
		if req.UpdateHeadSummary {
			for _, m := range unique {
				if m.Seq > prevReadable && m.Seq <= head.CommittedSeq && m.Seq > head.LastMsgSeq {
					head.LastMsgSeq = m.Seq
					head.LastMsgBrief = domain.MakeMsgBrief(m)
					head.LastMsgTimeMs = m.CreatedAtMs
				}
			}
			setFields["last_msg_seq"] = head.LastMsgSeq
			setFields["last_msg_brief"] = head.LastMsgBrief
			setFields["last_msg_time_ms"] = head.LastMsgTimeMs
		}

		if err := s.updateReadableHead(sc, sk, head, head.CommittedSeq, setFields); err != nil {
			return err
		}

		result = domain.CommitBatchResult{
			Committed:     unique,
			PrevReadable:  prevReadable,
			NewReadable:   head.CommittedSeq,
			PrevProjected: prevProjected,
			NewProjected:  head.ProjectedSeq,
		}
		return nil
	})
	return result, err
}

// ClaimWriterEpochs 在单次副本集事务内批量为多个互不相交的会话认领写代数（用于冷启动与批量接管分区）。
// 仅对无需封口空洞的会话（新建文档或 allocated_seq <= committed_seq）执行批量认领；
// 需要封口孤儿空洞的会话不在返回映射中，由调用方回退到单会话 ClaimWriterEpoch 处理。
func (s *TimelineStore) ClaimWriterEpochs(ctx context.Context, convKeys []string) (map[string]uint64, error) {
	if len(convKeys) == 0 {
		return nil, nil
	}
	sks := make([]string, 0, len(convKeys))
	ckBySK := make(map[string]domain.ConvKey, len(convKeys))
	for _, k := range convKeys {
		ck := domain.ParseConvKey(k)
		sk := ck.String()
		if _, exists := ckBySK[sk]; !exists {
			ckBySK[sk] = ck
			sks = append(sks, sk)
		}
	}
	var claimed map[string]uint64
	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		cur, err := s.heads.Find(sc, bson.M{"_id": bson.M{"$in": sks}})
		if err != nil {
			return err
		}
		existing := make(map[string]ConvHeadDocument, len(sks))
		for cur.Next(sc) {
			var doc ConvHeadDocument
			if err := cur.Decode(&doc); err != nil {
				_ = cur.Close(sc)
				return err
			}
			existing[doc.ID] = doc
		}
		if err := cur.Err(); err != nil {
			_ = cur.Close(sc)
			return err
		}
		_ = cur.Close(sc)

		now := time.Now().Unix()
		models := make([]mongo.WriteModel, 0, len(sks))
		out := make(map[string]uint64, len(sks))
		for _, sk := range sks {
			doc, ok := existing[sk]
			if ok && doc.AllocatedSeq > doc.CommittedSeq {
				// 该会话存在已发号未提交区间，交由单会话 ClaimWriterEpoch 走完整封口逻辑
				continue
			}
			ck := ckBySK[sk]
			if ok {
				models = append(models, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": sk, "writer_epoch": doc.WriterEpoch}).
					SetUpdate(bson.M{
						"$inc": bson.M{"writer_epoch": uint64(1), "write_version": uint64(1)},
						"$set": bson.M{"updated_at": now},
					}))
				out[sk] = doc.WriterEpoch + 1
			} else {
				models = append(models, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": sk}).
					SetUpdate(bson.M{
						"$inc": bson.M{"writer_epoch": uint64(1), "write_version": uint64(1)},
						"$set": bson.M{"updated_at": now},
						"$setOnInsert": bson.M{
							"app_id":          ck.AppID,
							"conv_id":         ck.ConvID,
							"allocated_seq":   int64(0),
							"committed_seq":   int64(0),
							"projected_seq":   int64(0),
							"written_max_seq": int64(0),
						},
					}).
					SetUpsert(true))
				out[sk] = 1
			}
		}
		if len(models) > 0 {
			res, err := s.heads.BulkWrite(sc, models, options.BulkWrite().SetOrdered(false))
			if err != nil {
				return err
			}
			if res.MatchedCount+res.UpsertedCount != int64(len(models)) {
				return domain.ErrStaleWriterEpoch
			}
		}
		claimed = out
		return nil
	})
	return claimed, err
}

// CommitMultiBatchTx 在单次副本集事务内合并提交同一 Kafka 分区内多个互不相交会话的消息批次（Group Commit），
// 保留完整的 Snapshot 读、Majority 写、writer_epoch 围栏、去重绑定与槽位 Write-Once 语义。
// 若批次中任一会话出现写代数失效或异常，整个事务回滚并返回错误，由调用方回退到单会话 CommitBatchTx 精确隔离。
func (s *TimelineStore) CommitMultiBatchTx(ctx context.Context, reqs []domain.CommitBatchReq) ([]domain.CommitBatchResult, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if len(reqs) == 1 {
		r, err := s.CommitBatchTx(ctx, reqs[0])
		if err != nil {
			return nil, err
		}
		return []domain.CommitBatchResult{r}, nil
	}

	type preparedReq struct {
		req   domain.CommitBatchReq
		ck    domain.ConvKey
		sk    string
	}
	prep := make([]preparedReq, len(reqs))
	sks := make([]string, 0, len(reqs))
	seenConv := make(map[string]struct{}, len(reqs))
	for i, req := range reqs {
		ck := domain.NewConvKey(req.AppID, req.ConvID)
		sk := ck.String()
		if _, dup := seenConv[sk]; dup {
			return nil, errors.New("duplicate conversation in multi-batch commit")
		}
		seenConv[sk] = struct{}{}
		prep[i] = preparedReq{req: req, ck: ck, sk: sk}
		sks = append(sks, sk)
	}

	var results []domain.CommitBatchResult
	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		// 1. 一次批量读取所有会话头文档
		headCur, err := s.heads.Find(sc, bson.M{"_id": bson.M{"$in": sks}})
		if err != nil {
			return err
		}
		headMap := make(map[string]ConvHeadDocument, len(sks))
		for headCur.Next(sc) {
			var doc ConvHeadDocument
			if err := headCur.Decode(&doc); err != nil {
				_ = headCur.Close(sc)
				return err
			}
			headMap[doc.ID] = doc
		}
		if err := headCur.Err(); err != nil {
			_ = headCur.Close(sc)
			return err
		}
		_ = headCur.Close(sc)

		// 校验各会话写代数并收集全部待查重绑定 ID
		type convWork struct {
			ck            domain.ConvKey
			sk            string
			req           domain.CommitBatchReq
			head          ConvHeadDocument
			headExists    bool
			prevReadable  int64
			prevProjected int64
			unique        []domain.Message
		}
		works := make([]convWork, len(prep))
		var allIdxDocIDs []string

		for i, p := range prep {
			head, exists := headMap[p.sk]
			if p.req.WriterEpoch > 0 {
				if !exists || head.WriterEpoch != p.req.WriterEpoch {
					return domain.ErrStaleWriterEpoch
				}
			} else if exists && head.WriterEpoch != 0 {
				return domain.ErrStaleWriterEpoch
			}
			if head.WrittenMaxSeq < head.CommittedSeq {
				head.WrittenMaxSeq = head.CommittedSeq
			}
			if head.AllocatedSeq < head.WrittenMaxSeq {
				head.AllocatedSeq = head.WrittenMaxSeq
			}
			unique := make([]domain.Message, 0, len(p.req.Msgs))
			seen := make(map[string]struct{}, len(p.req.Msgs))
			for _, m := range p.req.Msgs {
				if m.GuildCommand != nil {
					return errors.New("guild command in message batch")
				}
				m.GuildVersion = head.Guild.MemberVersion
				m.HotPush = head.Guild.Hot
				m.AppID = p.ck.AppID
				m.ConvID = p.ck.ConvID
				dk := domain.MessageDedupKey(m)
				if dk != "" {
					if _, dup := seen[dk]; dup {
						continue
					}
					seen[dk] = struct{}{}
					allIdxDocIDs = append(allIdxDocIDs, msgIndexDocID(p.ck, dk))
				}
				unique = append(unique, m)
			}
			works[i] = convWork{
				ck:            p.ck,
				sk:            p.sk,
				req:           p.req,
				head:          head,
				headExists:    exists,
				prevReadable:  head.CommittedSeq,
				prevProjected: head.ProjectedSeq,
				unique:        unique,
			}
		}

		// 2. 一次批量查询所有去重绑定文档
		boundByID := make(map[string]msgIndexDoc, len(allIdxDocIDs))
		if len(allIdxDocIDs) > 0 {
			idxCur, err := s.msgIndex.Find(sc, bson.M{"_id": bson.M{"$in": allIdxDocIDs}})
			if err != nil {
				return err
			}
			for idxCur.Next(sc) {
				var doc msgIndexDoc
				if err := idxCur.Decode(&doc); err != nil {
					_ = idxCur.Close(sc)
					return err
				}
				boundByID[doc.ID] = doc
			}
			if err := idxCur.Err(); err != nil {
				_ = idxCur.Close(sc)
				return err
			}
			_ = idxCur.Close(sc)
		}

		now := time.Now().Unix()
		nowMs := time.Now().UnixMilli()
		var initBucketModels []mongo.WriteModel
		var slotModels []mongo.WriteModel
		var idxModels []mongo.WriteModel
		headModels := make([]mongo.WriteModel, 0, len(works))
		out := make([]domain.CommitBatchResult, len(works))

		// 3. 逐会话在内存中发号、组装同桶合并写模型与会话头更新模型
		for i := range works {
			w := &works[i]
			if len(w.unique) == 0 {
				continue
			}
			allocSeq := w.head.AllocatedSeq
			for j := range w.unique {
				m := &w.unique[j]
				dk := domain.MessageDedupKey(*m)
				if dk != "" {
					docID := msgIndexDocID(w.ck, dk)
					if existing, ok := boundByID[docID]; ok && existing.Seq > 0 {
						m.Seq = existing.Seq
						if existing.ServerMsgID > 0 {
							m.ServerMsgID = existing.ServerMsgID
						}
						if !existing.Written {
							idxModels = append(idxModels, mongo.NewUpdateOneModel().
								SetFilter(bson.M{"_id": docID}).
								SetUpdate(bson.M{"$set": bson.M{"written": true}}))
						}
						continue
					}
				}
				if m.Seq <= 0 {
					allocSeq++
					m.Seq = allocSeq
				} else if m.Seq > allocSeq {
					allocSeq = m.Seq
				}
				if dk != "" {
					idxModels = append(idxModels, mongo.NewUpdateOneModel().
						SetFilter(bson.M{"_id": msgIndexDocID(w.ck, dk)}).
						SetUpdate(bson.M{
							"$set": bson.M{"written": true},
							"$setOnInsert": bson.M{
								"app_id":        w.ck.AppID,
								"conv_id":       w.ck.ConvID,
								"dedup_key":     dk,
								"server_msg_id": m.ServerMsgID,
								"seq":           m.Seq,
								"created_at":    now,
							},
						}).
						SetUpsert(true))
				}
			}

			sort.SliceStable(w.unique, func(a, b int) bool {
				return w.unique[a].Seq < w.unique[b].Seq
			})

			// 按桶聚合并合并同桶新增槽位写入；已有当前桶且无 SkipRanges 时跳过冗余 $setOnInsert
			prevWrittenMax := w.head.WrittenMaxSeq
			prevBucketIdx := int64(-1)
			if prevWrittenMax > 0 && len(w.head.SkipRanges) == 0 {
				prevBucketIdx = (prevWrittenMax - 1) / BucketSize
			}
			type bucketGroup struct {
				docID    string
				bIdx     int64
				allFresh bool
				msgs     []domain.Message
			}
			var bGroups []*bucketGroup
			bGroupMap := make(map[string]*bucketGroup)
			batchSeqSet := make(map[int64]bool, len(w.unique))
			maxBatchSeq := prevWrittenMax

			for _, m := range w.unique {
				if m.Seq <= 0 {
					continue
				}
				batchSeqSet[m.Seq] = true
				if m.Seq > maxBatchSeq {
					maxBatchSeq = m.Seq
				}
				docID, bIdx, _ := BucketID(w.sk, m.Seq)
				bg, exists := bGroupMap[docID]
				if !exists {
					bg = &bucketGroup{docID: docID, bIdx: bIdx, allFresh: true}
					bGroupMap[docID] = bg
					bGroups = append(bGroups, bg)
				}
				if m.Seq <= prevWrittenMax {
					bg.allFresh = false
				}
				bg.msgs = append(bg.msgs, m)
			}

			for _, bg := range bGroups {
				if bg.bIdx != prevBucketIdx {
					initBucketModels = append(initBucketModels, mongo.NewUpdateOneModel().
						SetFilter(bson.M{"_id": bg.docID}).
						SetUpdate(bson.M{
							"$setOnInsert": bson.M{
								"app_id":     w.ck.AppID,
								"conv_id":    w.ck.ConvID,
								"bucket_idx": bg.bIdx,
							},
						}).
						SetUpsert(true))
				}
				if bg.allFresh && len(bg.msgs) > 1 {
					// 同桶多条全新槽位合并为单次 Write-Once UpdateOne
					filter := bson.M{"_id": bg.docID}
					setSlots := make(bson.M, len(bg.msgs))
					minS, maxS := bg.msgs[0].Seq, bg.msgs[0].Seq
					for _, m := range bg.msgs {
						_, _, slot := BucketID(w.sk, m.Seq)
						slotKey := fmt.Sprintf("msgs.%d", slot)
						filter[slotKey] = bson.M{"$exists": false}
						setSlots[slotKey] = toStoredMsg(m)
						if m.Seq < minS {
							minS = m.Seq
						}
						if m.Seq > maxS {
							maxS = m.Seq
						}
					}
					slotModels = append(slotModels, mongo.NewUpdateOneModel().
						SetFilter(filter).
						SetUpdate(bson.M{
							"$set": setSlots,
							"$min": bson.M{"min_seq": minS},
							"$max": bson.M{"max_seq": maxS},
						}).
						SetUpsert(false))
				} else {
					for _, m := range bg.msgs {
						_, _, slot := BucketID(w.sk, m.Seq)
						slotKey := fmt.Sprintf("msgs.%d", slot)
						slotModels = append(slotModels, mongo.NewUpdateOneModel().
							SetFilter(bson.M{
								"_id":   bg.docID,
								slotKey: bson.M{"$exists": false},
							}).
							SetUpdate(bson.M{
								"$set": bson.M{slotKey: toStoredMsg(m)},
								"$min": bson.M{"min_seq": m.Seq},
								"$max": bson.M{"max_seq": m.Seq},
							}).
							SetUpsert(false))
					}
				}
			}

			w.head.AllocatedSeq = allocSeq
			w.head.WrittenMaxSeq = maxBatchSeq
			newReadable, prunedSkips, err := s.computeNextReadable(sc, w.sk, w.head, batchSeqSet)
			if err != nil {
				return err
			}
			w.head.CommittedSeq = newReadable
			w.head.SkipRanges = prunedSkips

			setFields := bson.M{
				"allocated_seq":   w.head.AllocatedSeq,
				"written_max_seq": w.head.WrittenMaxSeq,
				"committed_seq":   w.head.CommittedSeq,
				"skip_ranges":     w.head.SkipRanges,
				"updated_at":      now,
			}
			if w.head.CommittedSeq > w.head.ProjectedSeq && w.head.ProjectionDueAt == 0 {
				setFields["projection_due_at"] = nowMs
			}
			if w.req.DiffusionMode != 0 {
				setFields["diffusion_mode"] = w.req.DiffusionMode
			}
			if w.req.UpdateHeadSummary {
				for _, m := range w.unique {
					if m.Seq > w.prevReadable && m.Seq <= w.head.CommittedSeq && m.Seq > w.head.LastMsgSeq {
						w.head.LastMsgSeq = m.Seq
						w.head.LastMsgBrief = domain.MakeMsgBrief(m)
						w.head.LastMsgTimeMs = m.CreatedAtMs
					}
				}
				setFields["last_msg_seq"] = w.head.LastMsgSeq
				setFields["last_msg_brief"] = w.head.LastMsgBrief
				setFields["last_msg_time_ms"] = w.head.LastMsgTimeMs
			}

			if w.req.WriterEpoch > 0 {
				headModels = append(headModels, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": w.sk, "writer_epoch": w.req.WriterEpoch}).
					SetUpdate(bson.M{
						"$inc": bson.M{"write_version": uint64(1)},
						"$set": setFields,
					}))
			} else {
				headModels = append(headModels, mongo.NewUpdateOneModel().
					SetFilter(bson.M{
						"_id": w.sk,
						"$or": bson.A{
							bson.M{"writer_epoch": bson.M{"$exists": false}},
							bson.M{"writer_epoch": uint64(0)},
						},
					}).
					SetUpdate(bson.M{
						"$inc": bson.M{"write_version": uint64(1)},
						"$set": setFields,
						"$setOnInsert": bson.M{
							"app_id":        w.ck.AppID,
							"conv_id":       w.ck.ConvID,
							"projected_seq": int64(0),
							"writer_epoch":  uint64(0),
						},
					}).
					SetUpsert(true))
			}

			out[i] = domain.CommitBatchResult{
				Committed:     w.unique,
				PrevReadable:  w.prevReadable,
				NewReadable:   w.head.CommittedSeq,
				PrevProjected: w.prevProjected,
				NewProjected:  w.head.ProjectedSeq,
			}
		}

		// 4. 批量落桶（先建新桶再写槽位）
		if len(initBucketModels) > 0 {
			if _, err := s.buckets.BulkWrite(sc, initBucketModels, options.BulkWrite().SetOrdered(false)); err != nil {
				return err
			}
		}
		if len(slotModels) > 0 {
			if _, err := s.buckets.BulkWrite(sc, slotModels, options.BulkWrite().SetOrdered(false)); err != nil {
				return err
			}
		}
		// 5. 批量写去重绑定表
		if len(idxModels) > 0 {
			if _, err := s.msgIndex.BulkWrite(sc, idxModels, options.BulkWrite().SetOrdered(false)); err != nil {
				return err
			}
		}
		// 6. 一次性带 writer_epoch 条件更新全部会话头并形成文档级写锁冲突
		if len(headModels) > 0 {
			res, err := s.heads.BulkWrite(sc, headModels, options.BulkWrite().SetOrdered(false))
			if err != nil {
				return err
			}
			if res.MatchedCount+res.UpsertedCount != int64(len(headModels)) {
				return domain.ErrStaleWriterEpoch
			}
		}

		results = out
		return nil
	})
	return results, err
}

// ClaimWriterEpoch 由新接管 Kafka 分区的 Transfer 消费者调用：原子递增会话写代数以 fencing 旧消费者，
// 并把 (committed_seq, sealBeforeSeq] 内既无消息绑定又无槽位的空洞登记为 SkipRanges，防止可读水位永久卡住。
func (s *TimelineStore) ClaimWriterEpoch(ctx context.Context, convKey string, sealBeforeSeq int64) (uint64, error) {
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	var claimed uint64

	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		now := time.Now().Unix()
		var updated ConvHeadDocument
		err := s.heads.FindOneAndUpdate(sc,
			bson.M{"_id": sk},
			bson.M{
				"$inc": bson.M{
					"writer_epoch":  uint64(1),
					"write_version": uint64(1),
				},
				"$set": bson.M{"updated_at": now},
				"$setOnInsert": bson.M{
					"app_id":          ck.AppID,
					"conv_id":         ck.ConvID,
					"allocated_seq":   int64(0),
					"committed_seq":   int64(0),
					"projected_seq":   int64(0),
					"written_max_seq": int64(0),
				},
			},
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
		).Decode(&updated)
		if err != nil {
			return err
		}

		// 封口上界取 sealBeforeSeq 与当前 allocated_seq 的较大者，避免漏掉已发号但未落桶的区间。
		targetCeil := sealBeforeSeq
		if updated.AllocatedSeq > targetCeil {
			targetCeil = updated.AllocatedSeq
		}
		if targetCeil > updated.CommittedSeq {
			boundSeqs, err := s.loadBoundSeqSet(sc, ck, updated.CommittedSeq+1, targetCeil)
			if err != nil {
				return err
			}
			existingSlots, err := s.loadExistingSlotSeqs(sc, sk, updated.CommittedSeq+1, targetCeil)
			if err != nil {
				return err
			}
			skips := updated.SkipRanges
			var rangeStart int64
			// 逐 seq 扫描已绑定集合与已落槽集合，把连续缺失段合并登记为 skip 区间，这是孤儿空洞的兜底封口。
			for seq := updated.CommittedSeq + 1; seq <= targetCeil; seq++ {
				if !existingSlots[seq] && !boundSeqs[seq] {
					if rangeStart == 0 {
						rangeStart = seq
					}
				} else if rangeStart > 0 {
					skips = appendMergeSkipRange(skips, domain.SeqRange{From: rangeStart, To: seq - 1})
					rangeStart = 0
				}
			}
			if rangeStart > 0 {
				skips = appendMergeSkipRange(skips, domain.SeqRange{From: rangeStart, To: targetCeil})
			}
			updated.SkipRanges = skips
			if targetCeil > updated.AllocatedSeq {
				updated.AllocatedSeq = targetCeil
			}
			newReadable, prunedSkips, err := s.computeNextReadable(sc, sk, updated, nil)
			if err != nil {
				return err
			}
			if err := s.updateReadableHead(sc, sk, updated, newReadable, bson.M{
				"allocated_seq": updated.AllocatedSeq,
				"skip_ranges":   prunedSkips,
				"updated_at":    now,
			}); err != nil {
				return err
			}
		}
		claimed = updated.WriterEpoch
		return nil
	})
	return claimed, err
}

// RecordSeqSkip 是不带写代数校验的空洞封口入口，供兼容路径与单测使用；生产链路走 RecordSeqSkipWithEpoch。
func (s *TimelineStore) RecordSeqSkip(ctx context.Context, convKey string, fromSeq, toSeq int64) error {
	return s.RecordSeqSkipWithEpoch(ctx, convKey, 0, fromSeq, toSeq)
}

// RecordSeqSkipWithEpoch 在核验 writerEpoch 且目标区间无任何有效绑定/槽位后幂等封口空洞并推进可读水位；
// 由 SeqAllocator 在故障恢复跳号后、或消费者发现永久空洞时调用。
func (s *TimelineStore) RecordSeqSkipWithEpoch(ctx context.Context, convKey string, writerEpoch uint64, fromSeq, toSeq int64) error {
	// 非法区间直接忽略：空洞封口是补偿操作，不能因脏输入让主链路失败。
	if fromSeq <= 0 || toSeq < fromSeq {
		return nil
	}
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()

	return s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		var head ConvHeadDocument
		var err error
		if writerEpoch > 0 {
			head, err = s.lockAndFenceHeadTx(sc, ck, writerEpoch)
		} else {
			err = s.heads.FindOneAndUpdate(sc,
				bson.M{"_id": sk},
				bson.M{
					"$inc": bson.M{"write_version": uint64(1)},
					"$set": bson.M{"updated_at": time.Now().Unix()},
					"$setOnInsert": bson.M{
						"app_id":          ck.AppID,
						"conv_id":         ck.ConvID,
						"allocated_seq":   int64(0),
						"committed_seq":   int64(0),
						"projected_seq":   int64(0),
						"written_max_seq": int64(0),
						"writer_epoch":    uint64(0),
					},
				},
				options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
			).Decode(&head)
		}
		if err != nil {
			return err
		}

		// 强校验待封口区间未被任何有效消息绑定或占用
		boundSeqs, err := s.loadBoundSeqSet(sc, ck, fromSeq, toSeq)
		if err != nil {
			return err
		}
		existingSlots, err := s.loadExistingSlotSeqs(sc, sk, fromSeq, toSeq)
		if err != nil {
			return err
		}
		// 二次强校验：区间内只要有一条有效绑定或已落槽消息就拒绝封口，防止把真实消息标成空洞而永久跳过。
		for seq := fromSeq; seq <= toSeq; seq++ {
			if boundSeqs[seq] || existingSlots[seq] {
				return fmt.Errorf("cannot skip bound or occupied seq %d", seq)
			}
		}

		head.SkipRanges = appendMergeSkipRange(head.SkipRanges, domain.SeqRange{From: fromSeq, To: toSeq})
		if toSeq > head.AllocatedSeq {
			head.AllocatedSeq = toSeq
		}
		newReadable, prunedSkips, err := s.computeNextReadable(sc, sk, head, nil)
		if err != nil {
			return err
		}
		return s.updateReadableHead(sc, sk, head, newReadable, bson.M{
			"allocated_seq": head.AllocatedSeq,
			"skip_ranges":   prunedSkips,
			"updated_at":    time.Now().Unix(),
		})
	})
}

// LookupMsgBindings 批量查询 dedupKey 对应的既有绑定，供上层在消费前判断消息是否已处理；
// 是 domain.TimelineStore.LookupMsgBindings 的实现，只读不产生写副作用。
func (s *TimelineStore) LookupMsgBindings(ctx context.Context, convKey string, dedupKeys []string) (map[string]domain.MsgBinding, error) {
	ck := domain.ParseConvKey(convKey)
	return s.lookupBindingsInternal(ctx, ck, dedupKeys)
}

// lookupBindingsInternal 是 LookupMsgBindings 与 CommitBatchTx 共用的事务内查询实现，
// 用 _id $in 一次取出所有绑定，返回以 dedupKey 为键的映射。
func (s *TimelineStore) lookupBindingsInternal(ctx context.Context, ck domain.ConvKey, dedupKeys []string) (map[string]domain.MsgBinding, error) {
	if len(dedupKeys) == 0 {
		return nil, nil
	}
	docIDs := make([]string, 0, len(dedupKeys))
	for _, dk := range dedupKeys {
		if dk != "" {
			docIDs = append(docIDs, msgIndexDocID(ck, dk))
		}
	}
	if len(docIDs) == 0 {
		return nil, nil
	}
	cur, err := s.msgIndex.Find(ctx, bson.M{"_id": bson.M{"$in": docIDs}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	out := make(map[string]domain.MsgBinding, len(docIDs))
	for cur.Next(ctx) {
		var doc msgIndexDoc
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		out[doc.DedupKey] = domain.MsgBinding{
			AppID:       doc.AppID,
			ConvID:      doc.ConvID,
			DedupKey:    doc.DedupKey,
			ServerMsgID: doc.ServerMsgID,
			Seq:         doc.Seq,
			Written:     doc.Written,
		}
	}
	return out, cur.Err()
}

// BindMsgBindings 在 writerEpoch 校验后批量持久化去重绑定：已存在绑定直接沿用（先写者胜），
// 新绑定用 $setOnInsert 落库并以 $max 抬高 allocated_seq，供需要显式绑定的兼容链路调用。
func (s *TimelineStore) BindMsgBindings(ctx context.Context, convKey string, writerEpoch uint64, proposed map[string]domain.MsgBinding) (map[string]domain.MsgBinding, error) {
	if len(proposed) == 0 {
		return nil, nil
	}
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	var result map[string]domain.MsgBinding

	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		head, err := s.lockAndFenceHeadTx(sc, ck, writerEpoch)
		if err != nil {
			return err
		}
		allKeys := make([]string, 0, len(proposed))
		for dk := range proposed {
			allKeys = append(allKeys, dk)
		}
		existing, err := s.lookupBindingsInternal(sc, ck, allKeys)
		if err != nil {
			return err
		}

		now := time.Now().Unix()
		maxAlloc := head.AllocatedSeq
		var models []mongo.WriteModel
		out := make(map[string]domain.MsgBinding, len(proposed))

		for dk, b := range proposed {
			// 先写者胜：已有绑定一律返回旧值，重试请求不会改写 seq/serverMsgID。
			if win, ok := existing[dk]; ok && win.Seq > 0 {
				out[dk] = win
				continue
			}
			b.AppID = ck.AppID
			b.ConvID = ck.ConvID
			b.DedupKey = dk
			if b.Seq > maxAlloc {
				maxAlloc = b.Seq
			}
			out[dk] = b
			models = append(models, mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": msgIndexDocID(ck, dk)}).
				SetUpdate(bson.M{
					"$setOnInsert": bson.M{
						"app_id":        ck.AppID,
						"conv_id":       ck.ConvID,
						"dedup_key":     dk,
						"server_msg_id": b.ServerMsgID,
						"seq":           b.Seq,
						"written":       b.Written,
						"created_at":    now,
					},
				}).
				SetUpsert(true))
		}
		if len(models) > 0 {
			if _, err := s.msgIndex.BulkWrite(sc, models, options.BulkWrite().SetOrdered(true)); err != nil {
				return err
			}
		}
		// 用 $max 而非直接赋值，避免并发回写把 allocated_seq 拉低。
		if maxAlloc > head.AllocatedSeq {
			if _, err := s.heads.UpdateOne(sc, bson.M{"_id": sk}, bson.M{
				"$max": bson.M{"allocated_seq": maxAlloc},
			}); err != nil {
				return err
			}
		}
		result = out
		return nil
	})
	return result, err
}

// BatchAppend 是不带写代数校验的批量追加入口，供兼容路径与单测使用。
func (s *TimelineStore) BatchAppend(ctx context.Context, convKey string, msgs []domain.Message) error {
	return s.BatchAppendWithEpoch(ctx, convKey, 0, msgs)
}

// BatchAppendWithEpoch 在 writerEpoch 校验后按 Write-Once 语义把已分配好 seq 的消息批量落桶并推进水位；
// 与 CommitBatchTx 的区别是不负责发号和去重绑定，由 Transfer 在显式绑定后调用。
func (s *TimelineStore) BatchAppendWithEpoch(ctx context.Context, convKey string, writerEpoch uint64, msgs []domain.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()

	return s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		head, err := s.lockAndFenceHeadTx(sc, ck, writerEpoch)
		if err != nil {
			return err
		}

		bucketIdxs := make(map[string]int64)
		var slotModels []mongo.WriteModel
		var idxModels []mongo.WriteModel
		batchSeqSet := make(map[int64]bool, len(msgs))
		maxBatchSeq := head.WrittenMaxSeq
		now := time.Now().Unix()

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
			batchSeqSet[m.Seq] = true
			if m.Seq > maxBatchSeq {
				maxBatchSeq = m.Seq
			}
			docID, bIdx, slot := BucketID(sk, m.Seq)
			bucketIdxs[docID] = bIdx
			slotKey := fmt.Sprintf("msgs.%d", slot)

			// 槽位 Write-Once：已存在的槽位被过滤条件排除，保证重放不覆盖；$min/$max 同步桶边界。
			slotModels = append(slotModels, mongo.NewUpdateOneModel().
				SetFilter(bson.M{
					"_id":   docID,
					slotKey: bson.M{"$exists": false},
				}).
				SetUpdate(bson.M{
					"$set": bson.M{slotKey: toStoredMsg(m)},
					"$min": bson.M{"min_seq": m.Seq},
					"$max": bson.M{"max_seq": m.Seq},
				}).
				SetUpsert(false))

			if dk := domain.MessageDedupKey(m); dk != "" {
				idxModels = append(idxModels, mongo.NewUpdateOneModel().
					SetFilter(bson.M{"_id": msgIndexDocID(ck, dk)}).
					SetUpdate(bson.M{
						"$set": bson.M{"written": true},
						"$setOnInsert": bson.M{
							"app_id":        ck.AppID,
							"conv_id":       ck.ConvID,
							"dedup_key":     dk,
							"server_msg_id": m.ServerMsgID,
							"seq":           m.Seq,
							"created_at":    now,
						},
					}).
					SetUpsert(true))
			}
		}

		if len(slotModels) == 0 {
			return nil
		}

		initModels := make([]mongo.WriteModel, 0, len(bucketIdxs)+len(slotModels))
		for docID, bIdx := range bucketIdxs {
			initModels = append(initModels, mongo.NewUpdateOneModel().
				SetFilter(bson.M{"_id": docID}).
				SetUpdate(bson.M{
					"$setOnInsert": bson.M{
						"app_id":     ck.AppID,
						"conv_id":    ck.ConvID,
						"bucket_idx": bIdx,
					},
				}).
				SetUpsert(true))
		}
		initModels = append(initModels, slotModels...)

		if _, err := s.buckets.BulkWrite(sc, initModels, options.BulkWrite().SetOrdered(true)); err != nil {
			return err
		}
		if len(idxModels) > 0 {
			if _, err := s.msgIndex.BulkWrite(sc, idxModels, options.BulkWrite().SetOrdered(true)); err != nil {
				return err
			}
		}

		head.WrittenMaxSeq = maxBatchSeq
		if maxBatchSeq > head.AllocatedSeq {
			head.AllocatedSeq = maxBatchSeq
		}
		newReadable, prunedSkips, err := s.computeNextReadable(sc, sk, head, batchSeqSet)
		if err != nil {
			return err
		}
		return s.updateReadableHead(sc, sk, head, newReadable, bson.M{
			"allocated_seq":   head.AllocatedSeq,
			"written_max_seq": head.WrittenMaxSeq,
			"skip_ranges":     prunedSkips,
			"updated_at":      now,
		})
	})
}

// computeNextReadable 从当前 committed_seq+1 起向后扫描：遇到 SkipRanges 命中就整段跳过，遇到本批次已写 seq
// 或桶内已存在槽位就继续推进，直到第一个真正缺口为止，返回值即新的连续可读水位。
func (s *TimelineStore) computeNextReadable(ctx context.Context, scopedConv string, head ConvHeadDocument, batchSeqSet map[int64]bool) (int64, []domain.SeqRange, error) {
	cur := head.CommittedSeq
	// 第一段先吃本批次 seq 与 SkipRanges，避免为了判断已写数据去查库。
	for {
		next := cur + 1
		if jumpTo, ok := matchSkipRange(head.SkipRanges, next); ok {
			cur = jumpTo
			continue
		}
		if batchSeqSet != nil && batchSeqSet[next] {
			cur = next
			continue
		}
		break
	}

	// 第二段才回查桶内已落槽位，处理先前批次写入但需要本次一起推进连续水位的情况。
	if cur < head.WrittenMaxSeq {
		existing, err := s.loadExistingSlotSeqs(ctx, scopedConv, cur+1, head.WrittenMaxSeq)
		if err != nil {
			return 0, nil, err
		}
		for {
			next := cur + 1
			if jumpTo, ok := matchSkipRange(head.SkipRanges, next); ok {
				cur = jumpTo
				continue
			}
			if existing[next] || (batchSeqSet != nil && batchSeqSet[next]) {
				cur = next
				continue
			}
			break
		}
	}
	return cur, pruneSkipRanges(head.SkipRanges, cur), nil
}

// loadExistingSlotSeqs 回查 [fromSeq,toSeq] 内实际已落桶的 seq 集合，被 computeNextReadable 与空洞封口校验使用。
func (s *TimelineStore) loadExistingSlotSeqs(ctx context.Context, scopedConv string, fromSeq, toSeq int64) (map[int64]bool, error) {
	out := make(map[int64]bool)
	if toSeq < fromSeq || fromSeq <= 0 {
		return out, nil
	}
	// 用 seq 反推桶号区间，一次 $in 拉取所有相关桶，避免逐桶查询。
	startBucket := (fromSeq - 1) / BucketSize
	endBucket := (toSeq - 1) / BucketSize
	docIDs := make([]string, 0, endBucket-startBucket+1)
	for bIdx := startBucket; bIdx <= endBucket; bIdx++ {
		docIDs = append(docIDs, fmt.Sprintf("%s:%d", scopedConv, bIdx))
	}
	cur, err := s.buckets.Find(ctx, bson.M{"_id": bson.M{"$in": docIDs}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	for cur.Next(ctx) {
		var doc bucketDocRead
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		// 槽位号反推 seq：seq = bucket_idx*100 + slot + 1，再按区间过滤。
		for slotStr := range doc.Msgs {
			if slotIdx, pErr := strconv.Atoi(slotStr); pErr == nil {
				seq := doc.BucketIdx*BucketSize + int64(slotIdx) + 1
				if seq >= fromSeq && seq <= toSeq {
					out[seq] = true
				}
			}
		}
	}
	return out, cur.Err()
}

// loadBoundSeqSet 查询 [fromSeq,toSeq] 内已被去重绑定占用的 seq，防止封口空洞时误跳过真实消息；
// 依赖 (app_id,conv_id,seq) 索引。
func (s *TimelineStore) loadBoundSeqSet(ctx context.Context, ck domain.ConvKey, fromSeq, toSeq int64) (map[int64]bool, error) {
	out := make(map[int64]bool)
	cur, err := s.msgIndex.Find(ctx, bson.M{
		"app_id":  ck.AppID,
		"conv_id": ck.ConvID,
		"seq":     bson.M{"$gte": fromSeq, "$lte": toSeq},
	})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var doc msgIndexDoc
		if err := cur.Decode(&doc); err == nil && doc.Seq > 0 {
			out[doc.Seq] = true
		}
	}
	return out, cur.Err()
}

// appendMergeSkipRange 追加一个跳过区间并按起点排序、合并相邻或重叠区间，保证 SkipRanges 始终紧凑有序。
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

// matchSkipRange 判断 seq 是否落在某个跳过区间内，命中则返回该区间上界，供 computeNextReadable 整段跳转。
func matchSkipRange(list []domain.SeqRange, seq int64) (int64, bool) {
	for _, r := range list {
		if seq >= r.From && seq <= r.To {
			return r.To, true
		}
	}
	return 0, false
}

// pruneSkipRanges 丢弃上界已不超过当前可读水位的跳过区间，避免 SkipRanges 无界增长。
func pruneSkipRanges(list []domain.SeqRange, readableSeq int64) []domain.SeqRange {
	if len(list) == 0 {
		return nil
	}
	out := list[:0]
	for _, r := range list {
		if r.To > readableSeq {
			out = append(out, r)
		}
	}
	return out
}

// ReadRange 按 (afterSeq, untilSeq] 半开区间顺序读取最多 limit 条消息，是客户端增量拉消息的核心读路径；
// 游标由 afterSeq 承担，通过桶号区间加桶内槽位边界裁剪实现，避免全表扫描。
func (s *TimelineStore) ReadRange(ctx context.Context, convKey string, afterSeq, untilSeq int64, limit int) ([]domain.Message, error) {
	// afterSeq 下限收敛到 0；空区间或非法 limit 直接返回，不查库。
	afterSeq = max(afterSeq, 0)
	if limit <= 0 || untilSeq <= afterSeq {
		return nil, nil
	}
	ck := domain.ParseConvKey(convKey)
	// 由 afterSeq/untilSeq 反推需要扫描的桶区间，只取相关桶。
	startBucket := afterSeq / BucketSize
	endBucket := (untilSeq - 1) / BucketSize

	cur, err := s.buckets.Find(ctx, bson.M{
		"app_id": ck.AppID, "conv_id": ck.ConvID,
		"bucket_idx": bson.M{"$gte": startBucket, "$lte": endBucket},
		// 按 bucket_idx 升序保证消息全局有序；SetBatchSize 按 limit 控制单次拉取量，避免一次拉满所有桶。
	}, options.Find().SetSort(bson.D{{Key: "bucket_idx", Value: 1}}).
		SetBatchSize(int32(min(16, (limit-1)/BucketSize+2))))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	out := make([]domain.Message, 0, min(limit, BucketSize))
	for len(out) < limit && cur.Next(ctx) {
		var doc bucketDocRead
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		// 首尾桶按游标的槽位边界裁剪，中间桶取全量槽位，保证严格落在 (afterSeq, untilSeq] 内。
		slotStart := 0
		if doc.BucketIdx == startBucket {
			slotStart = int(afterSeq % BucketSize)
		}
		slotEnd := BucketSize - 1
		if doc.BucketIdx == endBucket {
			slotEnd = int((untilSeq - 1) % BucketSize)
		}
		for slot := slotStart; slot <= slotEnd && len(out) < limit; slot++ {
			if m, ok := doc.Msgs[strconv.Itoa(slot)]; ok {
				out = append(out, m.toDomain())
			}
		}
	}
	return out, cur.Err()
}

// MarkRecalled 在事务内把指定 (seq, serverMsgID) 的消息槽位标为已撤回并清空 payload，
// 是 domain.TimelineStore.MarkRecalled 的实现，被撤回处理链路调用。
func (s *TimelineStore) MarkRecalled(ctx context.Context, convKey string, seq int64, serverMsgID int64) error {
	return s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		return s.markRecalledTx(sc, domain.ParseConvKey(convKey).String(), seq, serverMsgID)
	})
}

// markRecalledTx 是 MarkRecalled 与 PersistRecall 共用的事务内撤回实现，
// 按与 CommitBatchTx 相同的顺序先锁会话头再改桶，避免死锁。
func (s *TimelineStore) markRecalledTx(sc mongo.SessionContext, scopedConv string, seq, serverMsgID int64) error {
	if seq <= 0 {
		return errors.New("invalid seq")
	}
	// 按与 CommitBatchTx 相同的顺序先取会话头再取桶，保证加锁顺序一致、避免并发事务死锁。
	if _, err := s.heads.UpdateOne(sc, bson.M{"_id": scopedConv},
		bson.M{"$inc": bson.M{"write_version": uint64(1)}}); err != nil {
		return err
	}
	docID, _, slot := BucketID(scopedConv, seq)
	slotPrefix := fmt.Sprintf("msgs.%d", slot)
	// 可选 serverMsgID 条件：带上时只有目标消息 ID 匹配才撤回，防止 seq 复用场景下误撤新消息。
	filter := bson.M{"_id": docID, slotPrefix: bson.M{"$exists": true}}
	if serverMsgID > 0 {
		filter[slotPrefix+".server_msg_id"] = serverMsgID
	}
	// 撤回只改 status 与 payload 两个字段，保留槽位本身：Write-Once 语义要求槽位一旦写入不再被覆盖。
	res, err := s.buckets.UpdateOne(sc, filter, bson.M{
		"$set": bson.M{
			slotPrefix + ".status":  domain.MsgStatusRecalled,
			slotPrefix + ".payload": nil,
		},
	})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return errors.New("message not found")
	}
	_, err = s.heads.UpdateOne(sc, bson.M{"_id": scopedConv, "last_msg_seq": seq}, bson.M{
		"$set": bson.M{"last_msg_brief": domain.MakeMsgBrief(domain.Message{Status: domain.MsgStatusRecalled})},
	})
	return err
}

// recallOutboxDoc 是撤回补偿 outbox 的文档结构，以确定性 ID 存一条待广播或落盘的撤回事件。
type recallOutboxDoc struct {
	ID    string    `bson:"_id"`
	Event storedMsg `bson:"event"`
}

// PersistRecall 在单事务内完成“标记撤回 + 写入补偿 outbox”，返回确定性 outbox ID；
// 由撤回入口调用，确保消息状态变更与异步补偿任务要么同时成功要么同时失败。
func (s *TimelineStore) PersistRecall(ctx context.Context, convKey string, targetSeq, targetMsgID int64, event domain.Message) (string, error) {
	sk := domain.ParseConvKey(convKey).String()
	// ID 取会话键加目标 seq：同一条消息的重复撤回请求只会命中同一个 outbox 文档（$setOnInsert 幂等）。
	id := fmt.Sprintf("%s:%d", sk, targetSeq)
	err := s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		if err := s.markRecalledTx(sc, sk, targetSeq, targetMsgID); err != nil {
			return err
		}
		_, err := s.recalls.UpdateOne(sc, bson.M{"_id": id}, bson.M{
			"$setOnInsert": bson.M{"event": toStoredMsg(event)},
		}, options.Update().SetUpsert(true))
		return err
	})
	return id, err
}

// ListPendingRecalls 按 _id 升序拉取待处理撤回补偿事件，供后台补偿协程批量消费；
// 不按创建时间排序是因为 ID 已含会话与 seq。
func (s *TimelineStore) ListPendingRecalls(ctx context.Context, limit int) ([]domain.PendingRecall, error) {
	if limit <= 0 {
		return nil, nil
	}
	cur, err := s.recalls.Find(ctx, bson.M{},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var results []domain.PendingRecall
	for cur.Next(ctx) {
		var doc recallOutboxDoc
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		results = append(results, domain.PendingRecall{ID: doc.ID, Event: doc.Event.toDomain()})
	}
	return results, cur.Err()
}

// CompleteRecall 删除已完成投递的 outbox 记录，由补偿协程在广播或落盘成功后调用。
func (s *TimelineStore) CompleteRecall(ctx context.Context, id string) error {
	_, err := s.recalls.DeleteOne(ctx, bson.M{"_id": id})
	return err
}

// docToMeta 把会话头文档映射为 domain.ConvHeadMeta，统一三水位与写代数的对外字段名。
func docToMeta(doc ConvHeadDocument) domain.ConvHeadMeta {
	return domain.ConvHeadMeta{GuildRevision: doc.Guild.Revision,
		AppID:         doc.AppID,
		ConvID:        doc.ConvID,
		AllocatedSeq:  doc.AllocatedSeq,
		ReadableSeq:   doc.CommittedSeq,
		ProjectedSeq:  doc.ProjectedSeq,
		WrittenMaxSeq: doc.WrittenMaxSeq,
		WriterEpoch:   doc.WriterEpoch,
		WriteVersion:  doc.WriteVersion,
		LastMsgSeq:    doc.LastMsgSeq,
		LastMsgBrief:  doc.LastMsgBrief,
		LastMsgTimeMs: doc.LastMsgTimeMs,
		DiffusionMode: doc.DiffusionMode,
	}
}

// GetConvHead 返回会话的连续可读水位（readable_seq）；文档不存在时返回 0 而非错误，简化首次同步调用方。
func (s *TimelineStore) GetConvHead(ctx context.Context, convKey string) (int64, error) {
	sk := domain.ParseConvKey(convKey).String()
	var doc ConvHeadDocument
	err := s.heads.FindOne(ctx, bson.M{"_id": sk}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return doc.CommittedSeq, nil
}

// GetConvHeadMeta 返回会话头完整元数据；不存在时返回只带租户与会话 ID 的零值对象，供上层据此初始化。
func (s *TimelineStore) GetConvHeadMeta(ctx context.Context, convKey string) (domain.ConvHeadMeta, error) {
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	var doc ConvHeadDocument
	err := s.heads.FindOne(ctx, bson.M{"_id": sk}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.ConvHeadMeta{AppID: ck.AppID, ConvID: ck.ConvID}, nil
	}
	if err != nil {
		return domain.ConvHeadMeta{}, err
	}
	return docToMeta(doc), nil
}

// BatchGetConvHeads 批量返回各会话的 readable_seq，仅返回水位大于 0 的条目，供批量会话摘要同步使用。
func (s *TimelineStore) BatchGetConvHeads(ctx context.Context, convKeys []string) (map[string]int64, error) {
	metas, err := s.BatchGetConvHeadMetas(ctx, convKeys)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(metas))
	for k, m := range metas {
		if m.ReadableSeq > 0 {
			out[k] = m.ReadableSeq
		}
	}
	return out, nil
}

// BatchGetConvHeadMetas 批量返回会话头元数据，用 $in 一次查询并按原始请求键回填，供批量摘要同步使用。
func (s *TimelineStore) BatchGetConvHeadMetas(ctx context.Context, convKeys []string) (map[string]domain.ConvHeadMeta, error) {
	out := make(map[string]domain.ConvHeadMeta, len(convKeys))
	if len(convKeys) == 0 {
		return out, nil
	}
	// 多个原始键可能规范化到同一个文档 ID，先去重再查询，并用 rawByDocID 在回填时还原一对多关系。
	docIDs := make([]string, 0, len(convKeys))
	rawByDocID := make(map[string][]string, len(convKeys))
	for _, rk := range convKeys {
		sk := domain.ParseConvKey(rk).String()
		if _, seen := rawByDocID[sk]; !seen {
			docIDs = append(docIDs, sk)
		}
		rawByDocID[sk] = append(rawByDocID[sk], rk)
	}
	cur, err := s.heads.Find(ctx, bson.M{"_id": bson.M{"$in": docIDs}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var doc ConvHeadDocument
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		meta := docToMeta(doc)
		for _, rk := range rawByDocID[doc.ID] {
			out[rk] = meta
		}
	}
	return out, cur.Err()
}

// AdvanceConvHead 在事务内抬高 written_max_seq/allocated_seq 并重算连续可读水位，
// 供外部显式推进会话头（如历史迁移）使用。
func (s *TimelineStore) AdvanceConvHead(ctx context.Context, convKey string, seq int64) error {
	ck := domain.ParseConvKey(convKey)
	sk := ck.String()
	return s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		now := time.Now().Unix()
		var head ConvHeadDocument
		err := s.heads.FindOneAndUpdate(sc,
			bson.M{"_id": sk},
			bson.M{
				"$inc": bson.M{"write_version": uint64(1)},
				"$max": bson.M{"written_max_seq": seq, "allocated_seq": seq},
				"$set": bson.M{"updated_at": now},
				"$setOnInsert": bson.M{
					"app_id":        ck.AppID,
					"conv_id":       ck.ConvID,
					"committed_seq": int64(0),
					"projected_seq": int64(0),
					"writer_epoch":  uint64(0),
				},
			},
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
		).Decode(&head)
		if err != nil {
			return err
		}
		newReadable, prunedSkips, err := s.computeNextReadable(sc, sk, head, nil)
		if err != nil {
			return err
		}
		return s.updateReadableHead(sc, sk, head, newReadable, bson.M{
			"skip_ranges": prunedSkips,
			"updated_at":  now,
		})
	})
}

// AdvanceProjectedSeq 仅单向推进 projected_seq（不超过 committed_seq），完全不涉及 writer_epoch，避免后台投影补偿抢占写代数。
// 可读水位与待投影标记在同一事务中一起提交，避免出现“已可读但无投影任务”的窗口。
// updateReadableHead 在当前事务内把可读水位与待投影标记一并写回会话头；
// 当可读水位超过已投影水位且尚无待投影标记时设置 projection_due_at，让后台补偿器扫描到。
func (s *TimelineStore) updateReadableHead(ctx mongo.SessionContext, scopedConv string, head ConvHeadDocument,
	readableSeq int64, fields bson.M,
) error {
	fields["committed_seq"] = readableSeq
	if readableSeq > head.ProjectedSeq && head.ProjectionDueAt == 0 {
		fields["projection_due_at"] = time.Now().UnixMilli()
	}
	_, err := s.heads.UpdateOne(ctx, bson.M{"_id": scopedConv}, bson.M{"$set": fields})
	return err
}

// AdvanceProjectedSeq 单向推进 projected_seq 且不超过 committed_seq，完全不触碰 writer_epoch；
// 由后台投影补偿器调用，避免补偿任务抢占 Kafka 消费者的写代数。
func (s *TimelineStore) AdvanceProjectedSeq(ctx context.Context, convKey string, projectedSeq int64) error {
	if projectedSeq <= 0 {
		return nil
	}
	_, err := s.heads.UpdateOne(ctx, bson.M{
		"_id":           domain.ParseConvKey(convKey).String(),
		"committed_seq": bson.M{"$gte": projectedSeq},
		"projected_seq": bson.M{"$lt": projectedSeq},
	}, mongo.Pipeline{{{Key: "$set", Value: bson.M{
		"projected_seq": projectedSeq,
		"projection_due_at": bson.M{"$cond": bson.A{
			bson.M{"$gt": bson.A{"$committed_seq", projectedSeq}},
			time.Now().UnixMilli(), "$$REMOVE",
		}},
	}}}})
	return err
}

// PostponeProjection 在投影失败时用 $max 推后下次重试时间，只在当前水位仍等于已投影水位时生效，
// 避免覆盖并发推进结果。
func (s *TimelineStore) PostponeProjection(ctx context.Context, convKey string, projectedSeq int64, retryAt time.Time) error {
	_, err := s.heads.UpdateOne(ctx, bson.M{
		"_id":           domain.ParseConvKey(convKey).String(),
		"committed_seq": bson.M{"$gt": projectedSeq},
		"projected_seq": projectedSeq,
	}, bson.M{"$max": bson.M{"projection_due_at": retryAt.UnixMilli()}})
	return err
}

// ListUnprojectedConvs 扫描 projection_due_at 已到期且大于 0 的会话并按到期时间排序返回一批待恢复投影的会话；
// 由后台投影补偿器调用，limit<=0 时默认取 100 条防止一次拉太多。
func (s *TimelineStore) ListUnprojectedConvs(ctx context.Context, limit int) ([]domain.ConvHeadMeta, error) {
	if limit <= 0 {
		limit = 100
	}
	cur, err := s.heads.Find(ctx,
		bson.M{"projection_due_at": bson.M{"$gt": int64(0), "$lte": time.Now().UnixMilli()}},
		options.Find().SetSort(bson.D{{Key: "projection_due_at", Value: 1}, {Key: "_id", Value: 1}}).
			SetLimit(int64(limit)),
	)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	var out []domain.ConvHeadMeta
	for cur.Next(ctx) {
		var doc ConvHeadDocument
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		out = append(out, docToMeta(doc))
	}
	return out, cur.Err()
}
