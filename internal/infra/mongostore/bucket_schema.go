// Package mongostore 定义时间线存储的 BSON 文档形状与分桶主键算法。
// 本文件只描述数据结构与索引约定，具体事务读写见同包 timeline_store.go；
// BucketDocument 与 ConvHeadDocument 分别对应消息桶集合与会话头在磁盘上的形态。
//
// 索引约定（实际创建见 timeline_store.go 的 ensureIndexes）：会话头以 (app_id, conv_id) 唯一索引服务单会话点查与 upsert，
// 部分索引 pending_projection 只覆盖 projection_due_at>0 的待投影会话，供后台补偿器按到期时间扫描而不必遍历全会话；
// 消息桶以 (app_id, conv_id, bucket_idx) 唯一索引服务按桶区间读取与幂等建桶；
// 去重绑定以 (app_id, conv_id, dedup_key) 唯一索引服务幂等判断，(app_id, conv_id, seq) 索引服务空洞封口时的区间占用校验。
package mongostore

import (
	"fmt"

	"github.com/shipim/shipim/internal/domain"
)

// 选 100 作为桶容量是为了在大文档与查询放大之间取平衡：桶太小文档数膨胀，太大则单桶重写与读取放大。
// BucketSize 定义 OpenIM 风格的 100 条消息分桶粒度。
const BucketSize = 100

// BucketDocument 对应生产 MongoDB 集合 `im_msg_buckets` 的文档结构（按 (app_id, conv_id, bucket_idx) 唯一索引）。
// _id 把租户、会话与桶号编码进主键，使分桶路由无需额外查询；MinSeq/MaxSeq 标记桶内已落库边界；
// Msgs 用 map 按槽位号直接寻址，既避免数组越界，也把稀疏空洞与真实消息区分开。
type BucketDocument struct {
	ID        string         `bson:"_id"`        // 复合主键 "<app_id>|<conv_id>:<bucket_idx>"
	AppID     string         `bson:"app_id"`     // 所属租户应用 ID
	ConvID    string         `bson:"conv_id"`    // 会话 ID
	BucketIdx int64          `bson:"bucket_idx"` // 桶编号 = (seq - 1) / 100
	MinSeq    int64          `bson:"min_seq"`    // 本桶内已落库消息的最小序号
	MaxSeq    int64          `bson:"max_seq"`    // 本桶内已落库消息的最大序号
	Msgs      map[string]any `bson:"msgs"`       // 槽位 "0".."99" -> 单条消息 BSON
}

// ConvHeadDocument 对应生产 MongoDB 集合 `im_conv_heads`（按 (app_id, conv_id) 唯一索引）：
// 在单事务中串行管理发号水位 AllocatedSeq、连续可读水位 CommittedSeq、投影检查点 ProjectedSeq 以及写锁版本 WriteVersion。
// ProjectionDueAt 进入部分索引 pending_projection，供投影补偿器按到期时间扫描；WriteVersion 的 $inc 是写代数 fencing
// 与并发 ClaimWriterEpoch 产生真实文档写冲突的关键；SkipRanges 把发号后未落桶的空洞显式封口，保证可读水位能连续推进。
type ConvHeadDocument struct {
	Guild           domain.GuildCommit   `bson:"guild,omitempty"`
	ProjectionDueAt int64                `bson:"projection_due_at,omitempty"` // 待投影调度时间戳（Unix 毫秒）；大于 0 时进入待投影部分索引
	ID              string               `bson:"_id"`                         // 规范租户会话复合主键 "<app_id>|<conv_id>"
	AppID           string               `bson:"app_id"`                      // 所属租户应用 ID
	ConvID          string               `bson:"conv_id"`                     // 会话 ID
	AllocatedSeq    int64                `bson:"allocated_seq"`               // 已分配最高序号
	CommittedSeq    int64                `bson:"committed_seq"`               // 连续可读最高水位（readable_seq）
	ProjectedSeq    int64                `bson:"projected_seq"`               // 已完成持久摘要投影的连续水位
	WrittenMaxSeq   int64                `bson:"written_max_seq"`             // 已写入分桶的最高序号
	WriterEpoch     uint64               `bson:"writer_epoch"`                // 单调写围栏代数
	WriteVersion    uint64               `bson:"write_version"`               // 每次事务条件修改自增，与 ClaimWriterEpoch 产生真实写冲突
	LastMsgSeq      int64                `bson:"last_msg_seq,omitempty"`      // 大群会话级最新消息序号
	LastMsgBrief    string               `bson:"last_msg_brief,omitempty"`    // 大群会话级最新消息预览
	LastMsgTimeMs   int64                `bson:"last_msg_time_ms,omitempty"`  // 大群会话级最新消息时间戳（Unix 毫秒）
	DiffusionMode   domain.DiffusionMode `bson:"diffusion_mode,omitempty"`    // 会话扩散模式（写扩散 / 纯读扩散）
	SkipRanges      []domain.SeqRange    `bson:"skip_ranges,omitempty"`       // 已封口的空洞序号区间列表（推进可读水位时自动跳过）
	UpdatedAtUnix   int64                `bson:"updated_at"`                  // 最后更新时间戳（Unix 秒）
}

// BucketID 根据规范租户会话键（"<app_id>|<conv_id>"）与消息 Seq 计算确定性分桶主键、桶号与槽位下标。
// 该函数是分桶策略的唯一实现：桶号决定文档归属，槽位决定文档内 key，二者都由 seq 确定性推导，
// 因此同一 seq 在任何副本上都落到同一槽位，Write-Once 幂等才成立；写路径与读路径必须共用它避免错位。
func BucketID(scopedConvKey string, seq int64) (docID string, bucketIdx int64, slot int) {
	ck := domain.ParseConvKey(scopedConvKey)
	// Seq 从 1 开始编号，按每 100 条划分为一个桶，桶内槽位范围为 0..99
	bucketIdx = (seq - 1) / BucketSize
	slot = int((seq - 1) % BucketSize)
	docID = fmt.Sprintf("%s:%d", ck.String(), bucketIdx)
	return docID, bucketIdx, slot
}
