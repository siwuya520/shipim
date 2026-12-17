//go:build linux

// Package gateway 实现 IM 系统的有状态公网 TCP 接入层：以 64 位唯一 connID 寻址长连接，
// 维护会话租约、房间订阅与有序下行分发，并屏蔽底层 FD 的并发串流风险。
package gateway

import "sync"

// EncodeConnIDEvent 将 64 位全局唯一不复用的连接 ID 编码进 Linux EpollEvent 的两个 32 位槽（Fd 与 Pad），
// 使 epoll 事件彻底携带连接注册身份而非易被内核复用的裸整数 FD。
func EncodeConnIDEvent(connID uint64) (lowFd int32, highPad int32) {
	// 低 32 位放入 EpollEvent.Fd，高 32 位右移后放入 EpollEvent.Pad，先转 uint32 再转 int32 保留全部比特位
	return int32(uint32(connID)), int32(uint32(connID >> 32))
}

// DecodeConnIDEvent 从 Linux EpollEvent 的 (Fd, Pad) 还原出完整的 64 位连接 ID。
func DecodeConnIDEvent(lowFd int32, highPad int32) uint64 {
	// 先分别转回无符号 uint32 防止负数符号位扩展，再把高 32 位左移 32 位与低 32 位按位或拼回 64 位 ID
	return uint64(uint32(lowFd)) | (uint64(uint32(highPad)) << 32)
}

// FDGuard 保护非阻塞底层文件描述符的并发读取、epoll 事件修改与幂等关闭：
//   - WithFD 仅包裹微秒级非阻塞 syscall.Read 与 EPOLL_CTL_ADD/MOD（绝不包裹可能因发送窗口满而挂起的 TCPConn.Write）；
//   - DetachAndInvalidate 持同一把 fdMu 在锁内执行 EPOLL_CTL_DEL 并将 fd 置为 -1，释放锁后再由外层调用 net.Conn.Close()，
//     彻底根除 FD 关闭后被内核瞬间复用给新连接导致的串流竞态！
type FDGuard struct {
	mu       sync.Mutex   // 互斥锁，串行化 FD 的读/修改与解绑失效操作
	fd       int          // 受保护的底层文件描述符，失效后置为 -1
	closed   bool         // 是否已完成解绑与失效标记（保证幂等）
	detachFn func(fd int) // 关闭前需执行的解绑回调（通常为 EPOLL_CTL_DEL）
}

// NewFDGuard 为指定的文件描述符创建 FDGuard 保护器。
func NewFDGuard(fd int) *FDGuard {
	return &FDGuard{fd: fd} // 记录初始底层 FD，closed 默认为 false
}

// RegisterAndBind 在单次持锁内完成首次 EPOLL_CTL_ADD 与关闭解绑钩子注册，防止注册途中并发 Close 漏删。
func (g *FDGuard) RegisterAndBind(addFn func(fd int) error, detachFn func(fd int)) error {
	g.mu.Lock()         // 加锁，确保注册期间不会与并发 Close 交错
	defer g.mu.Unlock() // 函数返回时自动解锁
	// 若连接已关闭或 fd 无效（Linux 合法 socket fd 必大于 0）则直接拒绝注册
	if g.closed || g.fd <= 0 {
		return ErrConnClosed // 返回连接已关闭错误
	}
	// 在锁内执行首次注册回调（通常是 EPOLL_CTL_ADD）
	if err := addFn(g.fd); err != nil {
		return err // 注册失败直接透传底层错误
	}
	// 注册成功后再保存解绑钩子，确保后续 DetachAndInvalidate 时成对清理
	g.detachFn = detachFn
	return nil // 注册与绑定完成
}

// WithFD 在连接尚未关闭且 fd 有效时持锁执行非阻塞系统调用闭包；严禁在 fn 内执行阻塞写或递归调用 Close。
func (g *FDGuard) WithFD(fn func(fd int) error) (active bool, err error) {
	g.mu.Lock()         // 加锁，防止执行系统调用期间另一协程关闭并释放该 FD
	defer g.mu.Unlock() // 闭包执行完后立即释放锁
	// 连接已关闭或 fd 已失效时返回 active=false，调用方据此直接退出不报错
	if g.closed || g.fd <= 0 {
		return false, nil
	}
	return true, fn(g.fd) // 在锁保护下把有效 fd 交给闭包执行微秒级非阻塞系统调用
}

// DetachAndInvalidate 幂等地在锁内完成 epoll 解绑并将 fd 置为 -1（返回后保证不再有任何协程能通过 WithFD 触碰旧 fd）。
func (g *FDGuard) DetachAndInvalidate() bool {
	g.mu.Lock()         // 加锁，等待在途的 WithFD 退出，并阻止后续 WithFD 进入
	defer g.mu.Unlock() // 清理完成后解锁
	// 幂等防重入：已经关闭过则直接返回 false
	if g.closed {
		return false
	}
	g.closed = true // 标记为已关闭，阻断后续一切 WithFD/RegisterAndBind 调用
	// 在 fd 置失效前先从 epoll 红黑树摘除，避免内核继续投递旧 fd 事件
	if g.detachFn != nil && g.fd > 0 {
		g.detachFn(g.fd) // 执行 EPOLL_CTL_DEL
	}
	g.fd = -1        // 将 fd 置为非法值 -1，彻底切断对旧内核句柄的引用
	g.detachFn = nil // 释放回调闭包引用，便于 GC 回收
	return true      // 返回 true 表示本次调用实际执行了解绑
}
