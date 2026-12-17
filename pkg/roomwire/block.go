// Package roomwire 实现内容寻址的群成员路由块与网关本地 LRU 缓存。
// 群分发器（internal/conv）把万人大群的接收连接切块并用 SHA-256 指纹标识，
// Gateway 只需按指纹缓存/命中路由块即可扇出，避免逐个推送和反复下发成员列表。
package roomwire

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"
	"sync"
)

const (
	// MaxTargetsPerBlock 限制单块最多承载 2,048 个目标（2048 * 24B ≈ 48KiB），
	// 确保 InstallBlock 请求安全落在 64KiB 单帧上限以内，不引发拆包或 RPC 阻塞。
	MaxTargetsPerBlock = 2048
	// DefaultCacheCapacity 为网关本地 LRU 路由块缓存默认容量（512 块 ≈ 24MB 内存上界）。
	DefaultCacheCapacity = 512
)

// 建块校验与缓存查询的三类哨兵错误：本地未命中、内容指纹不符、目标数超限。
var (
	ErrBlockMissing  = errors.New("roomwire: 网关本地未命中该路由块，需要中台按需安装")
	ErrKeyMismatch   = errors.New("roomwire: 路由块 SHA-256 内容指纹校验失败")
	ErrBlockTooLarge = errors.New("roomwire: 路由块目标数超过 2048 上限")
)

// Key 是路由块的 32 字节 SHA-256 内容寻址指纹。
// 注：“roomwire”为工程内部包名，对应业界通用的“内容寻址路由块缓存（Content-Addressed Routing Block）”。
type Key [32]byte

// Target 表示大群/频道中的一个在线接收连接，紧凑编码仅占 24 字节：
// UserID (8B) + ConnID (8B) + MinSeq (8B)。
type Target struct {
	UserID uint64 // 目标用户 ID（用于网关扇出前二次核验防串户）
	ConnID uint64 // 目标所在网关的连接 ID
	MinSeq int64  // 成员入群/清屏可见性下界：网关仅推送 seq > MinSeq 的消息
}

// Block 表示同一会话在同一台网关上的一批只读接收目标分块（最多 2,048 人）。
type Block struct {
	Key           Key      // 32B 内容指纹，作为缓存键与安装时的校验依据
	ConvID        string   // 所属会话 ID
	MemberVersion uint64   // 成员版本号；哈希分桶模式为 0，表示纯内容寻址
	Targets       []Target // 本块接收目标，最多 2048 个
}

// ComputeKey 对 (convID, memberVersion, targets) 计算确定性 SHA-256 指纹。
// 当 memberVersion 传入 0（哈希分桶模式）时，仅对块内实际目标内容做哈希，
// 使单人断线重连或增删只影响其所在分桶，其余分桶保持 100% 缓存命中。
// 由两个建块函数与 BlockCache.Install 的指纹校验共用。
func ComputeKey(convID string, memberVersion uint64, targets []Target) Key {
	h := sha256.New()
	var hdr [16]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(len(convID)))
	binary.LittleEndian.PutUint64(hdr[8:16], memberVersion)
	h.Write(hdr[:])
	h.Write([]byte(convID))

	var rec [24]byte
	for _, t := range targets {
		binary.LittleEndian.PutUint64(rec[0:8], t.UserID)
		binary.LittleEndian.PutUint64(rec[8:16], t.ConnID)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(t.MinSeq))
		h.Write(rec[:])
	}
	var out Key
	copy(out[:], h.Sum(nil))
	return out
}

// BuildBlocks 连续切片建块（适用于游戏联盟群等成员极稳定的场景）：
// 按 ConnID 排序去重后，每 2,048 人切为 1 个不可变内容寻址块。
func BuildBlocks(convID string, memberVersion uint64, targets []Target) []Block {
	dedup := sortAndDedupTargets(targets)
	if len(dedup) == 0 {
		return nil
	}
	var blocks []Block
	for start := 0; start < len(dedup); start += MaxTargetsPerBlock {
		end := start + MaxTargetsPerBlock
		if end > len(dedup) {
			end = len(dedup)
		}
		part := make([]Target, end-start)
		copy(part, dedup[start:end])
		blocks = append(blocks, Block{
			Key:           ComputeKey(convID, memberVersion, part),
			ConvID:        convID,
			MemberVersion: memberVersion,
			Targets:       part,
		})
	}
	return blocks
}

// BuildHashBucketBlocks 哈希分桶建块（适用于企业 IM 万人大群等偶发单人切网重连场景）：
// 先按 UserID % numBuckets 将成员路由到固定哈希桶，再对单桶内部按纯内容算 SHA-256（memberVersion=0）。
// 优势：某 1 名员工切 WiFi 重连换 ConnID 时，仅其所属的 1 个桶指纹变化重装，
// 其他桶指纹完全不变、继续 100% 命中网关缓存，彻底杜绝“连续切片前移导致全块雪崩失效”。
func BuildHashBucketBlocks(convID string, targets []Target) []Block {
	dedup := sortAndDedupTargets(targets)
	if len(dedup) == 0 {
		return nil
	}
	// 计算桶数：目标让每桶平均约 1,024 人（远低于 2,048 上限，给动态增长留足余量）
	numBuckets := (len(dedup) + 1023) / 1024
	if numBuckets < 1 {
		numBuckets = 1
	}
	buckets := make([][]Target, numBuckets)
	for _, t := range dedup {
		idx := int(t.UserID % uint64(numBuckets))
		buckets[idx] = append(buckets[idx], t)
	}

	var blocks []Block
	for _, b := range buckets {
		if len(b) == 0 {
			continue
		}
		// 若极端哈希偏斜导致单桶超过 2,048，兜底二次切块保证绝不超单帧上限
		for start := 0; start < len(b); start += MaxTargetsPerBlock {
			end := start + MaxTargetsPerBlock
			if end > len(b) {
				end = len(b)
			}
			part := make([]Target, end-start)
			copy(part, b[start:end])
			// 传入 memberVersion=0：仅按桶内真实成员列表计算纯内容哈希，最大化跨变更复用率
			blocks = append(blocks, Block{
				Key:           ComputeKey(convID, 0, part),
				ConvID:        convID,
				MemberVersion: 0,
				Targets:       part,
			})
		}
	}
	return blocks
}

// sortAndDedupTargets 在副本上按 (UserID, ConnID) 排序去重，避免改动调用方传入的目标切片。
func sortAndDedupTargets(targets []Target) []Target {
	if len(targets) == 0 {
		return nil
	}
	cp := make([]Target, len(targets))
	copy(cp, targets)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].UserID != cp[j].UserID {
			return cp[i].UserID < cp[j].UserID
		}
		return cp[i].ConnID < cp[j].ConnID
	})
	// 按 (UserID, ConnID) 去重，保留更严格的 MinSeq
	dedup := cp[:0]
	for _, t := range cp {
		if len(dedup) > 0 && dedup[len(dedup)-1].ConnID == t.ConnID && dedup[len(dedup)-1].UserID == t.UserID {
			if t.MinSeq > dedup[len(dedup)-1].MinSeq {
				dedup[len(dedup)-1].MinSeq = t.MinSeq
			}
			continue
		}
		dedup = append(dedup, t)
	}
	return dedup
}

// RawTargetBytes 返回热推送命中缓存时，单次推送省下的接收者名单元数据字节数（24B/人）。
func RawTargetBytes(targetCount int) int {
	return targetCount * 24
}

type cacheEntry struct {
	key   Key           // 缓存键，与 block.Key 一致，淘汰时用于删除 map 项
	block Block         // 缓存的只读路由块
	elem  *list.Element // LRU 链表节点指针，命中时 O(1) 前移
}

// BlockCache 是部署在每台 Gateway 内存中的并发安全 O(1) LRU 路由块缓存。
// 相比 GourmetShip 原版满 512 块时 Go map 伪随机删除（易误杀万人热群引发缓存抖动），
// 标准双向链表 + HashMap LRU 保证高频活跃大群始终常驻链表头部受保护。
type BlockCache struct {
	mu       sync.Mutex          // 保护以下全部字段，临界区内只做内存操作
	capacity int                 // 最大缓存块数，超出后淘汰最久未用块
	lru      *list.List          // 双向链表，头部为最近使用、尾部为最久未用
	items    map[Key]*cacheEntry // 指纹到链表节点的映射，支撑 O(1) 查找与淘汰
	hits     uint64              // 累计命中次数
	misses   uint64              // 累计未命中次数
}

// NewBlockCache 创建固定容量上限的 O(1) LRU 路由块缓存。
func NewBlockCache(capacity int) *BlockCache {
	if capacity <= 0 {
		capacity = DefaultCacheCapacity
	}
	return &BlockCache{
		capacity: capacity,
		lru:      list.New(),
		items:    make(map[Key]*cacheEntry, capacity),
	}
}

// Install 校验块大小与 SHA-256 指纹一致性，并将其写入 LRU 头部；容量满时淘汰最久未用块。
// 由网关收到中台下发的 InstallBlock 请求时调用。
func (c *BlockCache) Install(b Block) error {
	if len(b.Targets) > MaxTargetsPerBlock {
		return ErrBlockTooLarge
	}
	expected := ComputeKey(b.ConvID, b.MemberVersion, b.Targets)
	if b.Key != expected {
		return ErrKeyMismatch
	}
	// 深拷贝目标切片，保证缓存内部块完全不可变
	cp := make([]Target, len(b.Targets))
	copy(cp, b.Targets)
	b.Targets = cp

	c.mu.Lock() // 锁只包住 map/LRU 内存操作；哈希校验与深拷贝已在锁外完成
	defer c.mu.Unlock()
	if ent, ok := c.items[b.Key]; ok {
		ent.block = b
		c.lru.MoveToFront(ent.elem)
		return nil
	}
	if c.lru.Len() >= c.capacity { // 容量已满：淘汰尾部最久未用块，保护活跃热群
		oldest := c.lru.Back()
		if oldest != nil {
			ent := oldest.Value.(*cacheEntry)
			delete(c.items, ent.key)
			c.lru.Remove(oldest)
		}
	}
	ent := &cacheEntry{key: b.Key, block: b}
	ent.elem = c.lru.PushFront(ent)
	c.items[b.Key] = ent
	return nil
}

// Get 按 32B 指纹 O(1) 查找路由块，命中后提升到 LRU 链表头部。
// 由网关群分发路径在每次推送前调用。
func (c *BlockCache) Get(key Key) (Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.items[key]
	if !ok {
		c.misses++ // 计数与 map 查询共用同一把锁，保证快照一致
		return Block{}, ErrBlockMissing
	}
	c.hits++
	c.lru.MoveToFront(ent.elem)
	return ent.block, nil
}

// Stats 返回缓存命中次数、未命中次数与当前缓存块数。
func (c *BlockCache) Stats() (hits, misses uint64, size int) {
	c.mu.Lock() // 同一把锁下取值，三个数值属于同一时刻快照
	defer c.mu.Unlock()
	return c.hits, c.misses, len(c.items)
}
