// Package protocol 定义 Gateway 与客户端之间的 LTV 二进制线协议及配套工具。
// 接入层用它把 TCP 字节流拆成带命令字的业务帧（心跳、鉴权、上下行、同步、已读、撤回、直播间等），
// 并把预编码帧作为只读字节块并发复用于大群广播；JSON 请求关联字段见同包 request_id.go。
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

const (
	// LengthFieldSize 为帧长度字段字节数（2 字节小端无符号整数，数值包含 2 字节 Cmd + Payload 长度）。
	LengthFieldSize = 2
	// CmdFieldSize 为命令字字段字节数（2 字节小端无符号整数）。
	CmdFieldSize = 2
	// HeaderSize 为固定协议头总长度（4 字节：2B Len + 2B Cmd）。
	HeaderSize = LengthFieldSize + CmdFieldSize
	// MaxFrameSize 限制单帧最大长度为 64KiB-1，防止恶意构造超大长度字段导致网关内存 OOM。
	MaxFrameSize = 64*1024 - 1
)

// 2 字节 LTV 帧头承载的信令命令字（Cmd）定义。
const (
	CmdPing          uint16 = 1  // 客户端心跳请求
	CmdPong          uint16 = 2  // 服务端心跳响应
	CmdVerifyReq     uint16 = 10 // 首次建连鉴权与设备绑定请求
	CmdVerifyAck     uint16 = 11 // 鉴权绑定响应
	CmdReconnectReq  uint16 = 12 // 断线宽限租约内快速重连请求
	CmdReconnectAck  uint16 = 13 // 快速重连响应
	CmdUplinkMsg     uint16 = 20 // 客户端上行消息
	CmdUplinkAck     uint16 = 21 // 服务端上行受理/幂等确认
	CmdDownlinkPush  uint16 = 30 // 服务端下行单条实时推送
	CmdDownlinkBatch uint16 = 31 // 服务端下行合批推送（Change Merger 聚合结果）
	CmdDownlinkAck   uint16 = 32 // 客户端下行确认
	CmdSyncReq       uint16 = 40 // 分页增量补拉请求
	CmdSyncAck       uint16 = 41 // 增量补拉分页响应
	CmdSyncConvsReq  uint16 = 42 // 会话水位批量对账请求（发现存在未拉取消息的会话）
	CmdSyncConvsAck  uint16 = 43 // 会话水位批量对账响应
	CmdReadReport    uint16 = 50 // 已读位点上报
	CmdReadAck       uint16 = 51 // 已读同步/未读数响应
	CmdRecallReq     uint16 = 60 // 消息撤回请求
	CmdRecallAck     uint16 = 61 // 消息撤回响应
	CmdJoinRoom      uint16 = 70 // 客户端携业务方签发 room_token 进直播间（Gateway 本机验签 O(1) 登记）
	CmdJoinRoomAck   uint16 = 71 // 进直播间响应
	CmdLeaveRoom     uint16 = 72 // 客户端退直播间（Gateway 本机 O(1) 摘除）
	CmdLeaveRoomAck  uint16 = 73 // 退直播间响应
	CmdKickNotice    uint16 = 90 // 踢下线通知
)

// 以下哨兵错误供上层用 errors.Is 区分“长度字段非法”、“帧超限”与“全局读缓冲预算耗尽”三类解码失败。
var (
	ErrInvalidFrameLen         = errors.New("protocol: 非法帧长度（小于命令字长度）")
	ErrFrameTooLarge           = errors.New("protocol: 帧长度超过最大允许上限")
	ErrReadBufferQuotaExceeded = errors.New("protocol: 全局读缓冲内存预算已耗尽")
)

// ReadBufferBudget 统计并硬限制整个网关所有连接半包解码缓冲的总内存占用（防大规模半包 DoS 导致 OOM）。
type ReadBufferBudget struct {
	limit int64        // 全局读缓冲总字节上限（<=0 表示不限制）
	used  atomic.Int64 // 当前所有连接解码缓冲已占用的总容量字节数
}

// NewReadBufferBudget 创建指定上限的全局读缓冲内存配额器。
func NewReadBufferBudget(limit int64) *ReadBufferBudget {
	return &ReadBufferBudget{limit: limit}
}

// TryReserve 原子尝试申请 delta 字节读缓冲配额；若超限则回滚并返回 false。
func (b *ReadBufferBudget) TryReserve(delta int64) bool {
	if b == nil || b.limit <= 0 || delta <= 0 {
		return true
	}
	for {
		cur := b.used.Load()
		if cur+delta > b.limit {
			return false
		}
		if b.used.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

// Release 归还 delta 字节读缓冲配额。
func (b *ReadBufferBudget) Release(delta int64) {
	if b == nil || delta <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - delta
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// Used 返回当前已占用的全局读缓冲字节数。
func (b *ReadBufferBudget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}

// Limit 返回全局读缓冲上限字节数。
func (b *ReadBufferBudget) Limit() int64 {
	if b == nil {
		return 0
	}
	return b.limit
}

// Frame 表示从字节流中完整解码出的一帧 LTV 业务消息。
type Frame struct {
	Cmd     uint16 // 命令字，决定 Payload 的语义与后续处理分支
	Payload []byte // 业务载荷，已独立拷贝，可安全交给业务层异步引用
}

// ImmutableFrame 是预编码完成的只读字节帧。
// 大群/频道广播时编码一次，由所有目标连接并发只读复用，避免 N 倍序列化与内存拷贝开销。
type ImmutableFrame struct {
	raw []byte // 含 4 字节头的完整 LTV 字节，构造后不再修改
}

// Bytes 返回底层编码好的只读字节切片，调用方严禁修改其内容。
func (f ImmutableFrame) Bytes() []byte {
	return f.raw
}

// FromRaw 将已编码好的完整 LTV 线协议字节（例如通过 gRPC 跨进程传入的预编码帧）包装为只读 ImmutableFrame。
func FromRaw(raw []byte) ImmutableFrame {
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return ImmutableFrame{raw: cp}
}

// Len 返回编码后的完整字节长度（含 4 字节协议头）。
func (f ImmutableFrame) Len() int {
	return len(f.raw)
}

// Encode 将命令字与消息体编码为不可变 LTV 二进制帧：
// 格式：[2B 小端长度 = 2 + len(payload)][2B 小端 Cmd][Payload]。
func Encode(cmd uint16, payload []byte) (ImmutableFrame, error) {
	bodyLen := CmdFieldSize + len(payload)
	if bodyLen > MaxFrameSize { // 编码侧提前拦截，避免产出解码端必然判非法的超大帧
		return ImmutableFrame{}, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, bodyLen, MaxFrameSize)
	}
	buf := make([]byte, LengthFieldSize+bodyLen)
	binary.LittleEndian.PutUint16(buf[0:2], uint16(bodyLen))
	binary.LittleEndian.PutUint16(buf[2:4], cmd)
	copy(buf[4:], payload)
	return ImmutableFrame{raw: buf}, nil
}

// StreamDecoder 面向 TCP 字节流执行“非阻塞增量”LTV 解码，解决粘包与拆包问题。
// 专为 Linux EPOLLONESHOT 事件循环设计：
//   - 懒分配缓冲：空闲连接与整帧消费完后 buf 为 nil（零常驻堆内存）；
//   - 支持鉴权前后动态调整 maxSize（未鉴权 4KB，鉴权后放宽）；
//   - 可选绑定全局 ReadBufferBudget，超限立即拒绝扩容防大规模半包 DoS OOM。
type StreamDecoder struct {
	mu           sync.Mutex        // 保护解码缓冲与并发 Close/Release 互斥
	buf          []byte            // 跨多次 syscall.Read 保留的未完整解码残余字节（空闲时为 nil）
	maxSize      int               // 当前允许的单帧长度硬上限
	budget       *ReadBufferBudget // 可选全局读缓冲总内存配额器
	accountedCap int64             // 当前连接已向 budget 记账的缓冲容量字节数
}

// NewStreamDecoder 创建带单帧长度上限保护的粘包/半包拆包器（懒分配，空闲占 0 字节缓冲）。
func NewStreamDecoder(maxSize int) *StreamDecoder {
	if maxSize <= CmdFieldSize || maxSize > MaxFrameSize {
		maxSize = MaxFrameSize
	}
	return &StreamDecoder{
		maxSize: maxSize,
	}
}

// SetBudget 为解码器绑定全局读缓冲总内存预算。
func (d *StreamDecoder) SetBudget(budget *ReadBufferBudget) {
	d.mu.Lock()
	d.budget = budget
	d.mu.Unlock()
}

// SetMaxSize 动态更新单帧最大允许长度（例如未鉴权 4KB -> 鉴权通过后放宽到业务上限）。
func (d *StreamDecoder) SetMaxSize(maxSize int) {
	if maxSize <= CmdFieldSize || maxSize > MaxFrameSize {
		maxSize = MaxFrameSize
	}
	d.mu.Lock()
	d.maxSize = maxSize
	d.mu.Unlock()
}

// BufferedLen 返回当前滞留在解码器内的未完成半包字节数。
func (d *StreamDecoder) BufferedLen() int {
	d.mu.Lock()
	n := len(d.buf)
	d.mu.Unlock()
	return n
}

// Release 释放解码器底层缓冲并向全局预算归还已记账容量（连接关闭时调用）。
func (d *StreamDecoder) Release() {
	d.mu.Lock()
	d.releaseBufLocked()
	d.mu.Unlock()
}

func (d *StreamDecoder) releaseBufLocked() {
	if d.accountedCap > 0 && d.budget != nil {
		d.budget.Release(d.accountedCap)
	}
	d.accountedCap = 0
	d.buf = nil
}

func (d *StreamDecoder) syncBudgetLocked(targetCap int64) bool {
	if d.budget == nil {
		d.accountedCap = targetCap
		return true
	}
	if targetCap > d.accountedCap {
		if !d.budget.TryReserve(targetCap - d.accountedCap) {
			return false
		}
		d.accountedCap = targetCap
		return true
	}
	if targetCap < d.accountedCap {
		d.budget.Release(d.accountedCap - targetCap)
		d.accountedCap = targetCap
	}
	return true
}

// Feed 喂入本次从 socket 读到的增量字节，提取所有已收齐的完整帧。
// 尚未收齐的尾部半包会留在内部缓冲区，等待下一次 epoll 读事件补齐。
func (d *StreamDecoder) Feed(incoming []byte) ([]Frame, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(incoming) > 0 {
		// 提前检查帧头：若刚凑齐或已有 2 字节长度头且非法/超限，直接拒绝而不触发大块内存扩容。
		if len(d.buf) == 0 && len(incoming) >= LengthFieldSize {
			peekLen := int(binary.LittleEndian.Uint16(incoming[:LengthFieldSize]))
			if peekLen < CmdFieldSize {
				return nil, fmt.Errorf("%w: %d < %d", ErrInvalidFrameLen, peekLen, CmdFieldSize)
			}
			if peekLen > d.maxSize {
				return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, peekLen, d.maxSize)
			}
		}

		needed := len(d.buf) + len(incoming)
		if needed > cap(d.buf) {
			// 按需精准计算目标容量（避免 Go append 在 64KB 边界倍增到 128KB），先向全局配额申请再分配。
			nextCap := needed
			if nextCap < 256 {
				nextCap = 256
			} else if cap(d.buf) > 0 && nextCap < cap(d.buf)*2 {
				nextCap = cap(d.buf) * 2
			}
			maxAllowedCap := LengthFieldSize + d.maxSize + len(incoming)
			if nextCap > maxAllowedCap {
				nextCap = needed
			}
			if !d.syncBudgetLocked(int64(nextCap)) {
				d.releaseBufLocked()
				return nil, ErrReadBufferQuotaExceeded
			}
			grown := make([]byte, len(d.buf), nextCap)
			copy(grown, d.buf)
			d.buf = grown
		}
		d.buf = append(d.buf, incoming...)
		if int64(cap(d.buf)) != d.accountedCap {
			if !d.syncBudgetLocked(int64(cap(d.buf))) {
				d.releaseBufLocked()
				return nil, ErrReadBufferQuotaExceeded
			}
		}
	}

	var frames []Frame
	offset := 0
	for len(d.buf)-offset >= LengthFieldSize {
		frameLen := int(binary.LittleEndian.Uint16(d.buf[offset : offset+LengthFieldSize]))
		if frameLen < CmdFieldSize {
			d.releaseBufLocked()
			return frames, fmt.Errorf("%w: %d < %d", ErrInvalidFrameLen, frameLen, CmdFieldSize)
		}
		if frameLen > d.maxSize {
			d.releaseBufLocked()
			return frames, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, frameLen, d.maxSize)
		}
		total := LengthFieldSize + frameLen
		if len(d.buf)-offset < total {
			break // 半包：字节未收齐，退出循环等待下次读就绪事件
		}
		cmd := binary.LittleEndian.Uint16(d.buf[offset+LengthFieldSize : offset+HeaderSize])
		payloadLen := frameLen - CmdFieldSize
		payload := make([]byte, payloadLen)
		copy(payload, d.buf[offset+HeaderSize:offset+total])
		frames = append(frames, Frame{Cmd: cmd, Payload: payload})
		offset += total
	}
	if offset > 0 {
		rem := len(d.buf) - offset
		if rem == 0 {
			// 所有已收字节均已消费完毕：直接置 nil 并归还全局预算，空闲连接零读缓冲内存！
			d.releaseBufLocked()
		} else {
			if cap(d.buf) > 16*1024 && rem <= 4*1024 {
				shrunk := make([]byte, rem)
				copy(shrunk, d.buf[offset:])
				d.buf = shrunk
				_ = d.syncBudgetLocked(int64(cap(d.buf)))
			} else {
				copy(d.buf, d.buf[offset:])
				d.buf = d.buf[:rem]
			}
		}
	}
	return frames, nil
}
