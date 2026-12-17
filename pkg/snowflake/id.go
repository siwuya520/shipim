// Package snowflake 提供带时钟回拨保护的 64 位 Snowflake 分布式唯一 ID 生成器。
// 消息核心用它生成全局唯一的 server_msg_id，网关用它生成跨进程重启不冲突的 connID（替代 fd 复用）。
package snowflake

import (
	"sync"
	"time"
)

// ID 的位布局为：时间差(41bit) | 节点号(10bit) | 毫秒内序号(12bit)。
const (
	epochMs   int64 = 1704067200000 // 起始纪元：2024-01-01T00:00:00Z
	nodeBits  uint  = 10            // 节点编号位宽：支持 1024 个独立进程/实例
	seqBits   uint  = 12            // 同毫秒自增序列位宽：单节点每毫秒可生成 4096 个唯一 ID
	maxSeq    int64 = (1 << seqBits) - 1
	nodeShift uint  = seqBits
	timeShift uint  = nodeBits + seqBits
)

// MaxNodeID 是 10 位节点号能表示的最大值。
const MaxNodeID int64 = (1 << nodeBits) - 1

// Generator 是带时钟回拨保护的 64 位 Snowflake 分布式唯一 ID 生成器。
// 用于生成全局唯一 server_msg_id 与跨进程重启不冲突的 connID（解决 Plato 原版 fd 复用问题）。
type Generator struct {
	mu     sync.Mutex // 保护 lastMs/seq 两个状态，保证节点内 ID 严格单调
	nodeID int64      // 节点编号（0..1023），用于多实例之间隔离 ID 空间
	lastMs int64      // 上次生成 ID 的逻辑毫秒，时钟回拨时作为冻结下界
	seq    int64      // 同一逻辑毫秒内的自增序号，用尽后等待进入下一毫秒
}

// New 创建指定节点号（0..1023）的 Snowflake 生成器。
// 节点号按位与 MaxNodeID 收敛到合法范围；由各进程启动时按实例编号调用。
func New(nodeID int64) *Generator {
	return &Generator{nodeID: nodeID & MaxNodeID}
}

// Next 返回下一个严格单调递增的正整数 64 位 ID。
// 由消息与连接创建路径调用；回拨判断与序号推进必须原子完成，故用 Mutex 而非对单一字段做 CAS。
func (g *Generator) Next() int64 {
	g.mu.Lock() // lastMs 与 seq 需同时更新，锁内完成整个判定与推进
	defer g.mu.Unlock()

	now := time.Now().UnixMilli()
	if now < g.lastMs {
		// 发生 NTP 时钟回拨时，逻辑冻结在 lastMs 靠序列号继续推进，绝不生成重复或倒退 ID
		now = g.lastMs
	}
	if now == g.lastMs {
		g.seq = (g.seq + 1) & maxSeq
		if g.seq == 0 {
			// 同毫秒内 4096 个序号耗尽，自旋等待进入下一毫秒
			for now <= g.lastMs {
				now = time.Now().UnixMilli()
			}
		}
	} else {
		g.seq = 0
	}
	g.lastMs = now
	return ((now - epochMs) << timeShift) | (g.nodeID << nodeShift) | g.seq
}
