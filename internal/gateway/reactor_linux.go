//go:build linux

// Package gateway 实现 IM 系统的有状态公网 TCP 接入层：以 64 位唯一 connID 寻址长连接，
// 维护会话租约、房间订阅与有序下行分发，并屏蔽底层 FD 的并发串流风险。
package gateway

import (
	"errors"
	"net"
	"runtime"
	"syscall"
	"time"
)

// makeConnEpollEvent 构造携带 64 位连接 ID 的 EPOLLONESHOT 读事件。
func makeConnEpollEvent(connID uint64) syscall.EpollEvent {
	lowFd, highPad := EncodeConnIDEvent(connID) // 将 64 位 connID 拆分为低 32 位和高 32 位
	return syscall.EpollEvent{
		Events: syscall.EPOLLIN | syscall.EPOLLONESHOT | syscall.EPOLLRDHUP, // 监听可读、单次触发防多协程抢读、对端半关闭事件
		Fd:     lowFd,                                                       // 存放 64 位 connID 低 32 位（非裸 FD）
		Pad:    highPad,                                                     // 存放 64 位 connID 高 32 位
	}
}

// serveListener 在 Linux 环境下启用原生 EPOLLONESHOT Reactor 模型：
//   - EpollEvent 携带 64 位唯一不复用 connID（而非裸 FD），彻底根除已返回旧事件误分发给复用同一 FD 的新连接；
//   - 所有非阻塞 syscall.Read 与 EPOLL_CTL_ADD/MOD/DEL 均受 Conn.fdGuard（fdMu）保护，与 Close 解绑严格串行。
func (g *Gateway) serveListener(ln net.Listener) error {
	// 未开启 epoll 时退化为标准每连接 goroutine 模型（常用于 A/B 压测对照）
	if !g.cfg.UseEpoll {
		return g.serveStandardTCP(ln)
	}
	// 创建内核 epoll 实例，EPOLL_CLOEXEC 保证 fork/exec 子进程不继承该句柄
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		// 创建失败时自动降级到标准 TCP 模型，确保服务可启动
		return g.serveStandardTCP(ln)
	}

	// 按可用 CPU 核数的 4 倍计算固定读工作协程数，并夹紧到 [8, 128] 区间
	workers := runtime.GOMAXPROCS(0) * 4
	if workers < 8 {
		workers = 8 // 保证低核机器至少有 8 个并发读协程
	} else if workers > 128 {
		workers = 128 // 防止超大核数机器开出过多读协程造成调度开销
	}
	// 创建有界任务通道，缓冲容量为工作协程数的 4 倍，平滑 EpollWait 突发事件
	workCh := make(chan *Conn, workers*4)
	for i := 0; i < workers; i++ {
		g.wg.Add(1) // 纳入优雅停机等待组
		go func() {
			defer g.wg.Done()         // 协程退出时通知等待组
			buf := make([]byte, 4096) // 每个读协程复用一块固定 4KB 读缓冲，零额外堆分配
			for {
				select {
				case c := <-workCh: // 领到一条可读就绪的连接
					g.handleEpollRead(epfd, c, buf) // 非阻塞抽干该连接数据并拆帧派发
				case <-g.ctx.Done(): // 收到网关停机信号立即退出
					return
				}
			}
		}()
	}

	// 启动 EpollWait 主事件循环协程：批量捞取就绪事件并按 64 位 connID 分发给工作池
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()                         // 停机退出时释放等待组计数
		defer syscall.Close(epfd)                 // 退出时关闭内核 epoll 文件描述符
		events := make([]syscall.EpollEvent, 256) // 每次最多批量捞取 256 个就绪事件
		for {
			if g.ctx.Err() != nil { // 检查停机上下文，已取消则退出循环
				return
			}
			// 阻塞等待就绪事件，200ms 超时返回一次以便检查 g.ctx.Done()
			n, err := syscall.EpollWait(epfd, events, 200)
			if err != nil {
				// 系统调用被信号打断属于正常现象，直接继续下一轮等待
				if errors.Is(err, syscall.EINTR) {
					continue
				}
				return // 其他致命错误退出事件循环
			}
			for i := 0; i < n; i++ {
				// 从 (Fd, Pad) 还原 64 位唯一连接 ID 并查 256 分片连接表，旧 FD 事件绝不会命中新连接
				connID := DecodeConnIDEvent(events[i].Fd, events[i].Pad)
				c, ok := g.GetConn(connID)
				if !ok || c == nil || c.closed.Load() {
					continue // 连接已注销或已关闭，忽略迟到事件
				}
				// 检测错误、挂断或对端半关闭事件，直接触发幂等关闭回收资源
				if events[i].Events&(syscall.EPOLLERR|syscall.EPOLLHUP|syscall.EPOLLRDHUP) != 0 {
					c.Close()
					continue
				}
				// 将就绪连接投递给固定读工作池异步执行非阻塞读与解帧
				select {
				case workCh <- c:
				case <-g.ctx.Done(): // 投递期间若网关停机则直接退出
					return
				}
			}
		}
	}()

	// 启动 Accept 循环协程：接收公网 TCP 新连接、配置非阻塞并挂入 epoll
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		for {
			raw, err := ln.Accept() // 阻塞等待新 TCP 连接接入
			if err != nil {
				if g.ctx.Err() != nil { // 监听器因停机被关闭，正常退出
					return
				}
				continue // 瞬时 Accept 错误忽略并继续接收
			}
			// 仅标准 *net.TCPConn 支持提取底层裸 FD，非 TCP 连接直接关闭
			tcpConn, ok := raw.(*net.TCPConn)
			if !ok {
				_ = raw.Close()
				continue
			}
			// 显式关闭 Nagle 算法，避免小包撞上 Delayed ACK 产生 40~200ms 延迟
			_ = tcpConn.SetNoDelay(true)
			sc, err := tcpConn.SyscallConn() // 获取底层 raw syscall 控制器（零 dup 开销）
			if err != nil {
				_ = raw.Close()
				continue
			}
			// 在 Go 标准库引用锁保护下取出底层 FD，并将其设为非阻塞模式
			var connFD int
			var ctrlErr error
			if err := sc.Control(func(fd uintptr) {
				connFD = int(fd)                            // 记录内核真实 FD 编号
				ctrlErr = syscall.SetNonblock(connFD, true) // 设为非阻塞，防止 syscall.Read 卡死工作池协程
			}); err != nil || ctrlErr != nil {
				_ = raw.Close()
				continue
			}
			// 校验连接数与未鉴权上限、分配 64 位雪花 connID 并登记到 256 分片连接表
			c, err := g.registerConn(raw, connFD)
			if err != nil {
				// 尚未纳入连接生命周期（如超限或正在排空），直接关闭原始句柄
				_ = raw.Close()
				continue
			}
			// 构造携带 64 位 connID 的事件，在 FDGuard 锁内完成首次 EPOLL_CTL_ADD 并绑定关闭时的 DEL 钩子
			ev := makeConnEpollEvent(c.id)
			if err := c.fdGuard.RegisterAndBind(
				func(fd int) error {
					return syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, fd, &ev) // 挂入内核 epoll 监听
				},
				func(fd int) {
					_ = syscall.EpollCtl(epfd, syscall.EPOLL_CTL_DEL, fd, nil) // 关闭前先从 epoll 摘除
				},
			); err != nil {
				c.Close() // 注册失败则走统一幂等关闭路径清理连接表与句柄
			}
		}
	}()

	return nil
}

// handleEpollRead 仅在 fdMu 内执行单次微秒级非阻塞 syscall.Read，锁外执行帧解码与业务派发，严禁锁内递归调用 Close。
func (g *Gateway) handleEpollRead(epfd int, c *Conn, buf []byte) {
	if c.closed.Load() { // 入口快判：连接已关闭直接返回
		return
	}
	for {
		var n int
		var readErr error
		// 仅在 fdMu 锁内执行一次微秒级非阻塞 syscall.Read，确保不会读到已关闭并被复用的旧 FD
		active, _ := c.fdGuard.WithFD(func(fd int) error {
			n, readErr = syscall.Read(fd, buf)
			return nil
		})
		if !active { // 连接已 DetachAndInvalidate，立即退出
			return
		}
		if n > 0 {
			// 在锁外将刚读出的字节流喂入 LTV 增量解码器（含未鉴权 4KB 与全局读缓冲配额校验）
			frames, decErr := c.decoder.Feed(buf[:n])
			if decErr != nil { // 畸形帧、超长帧或全局读缓冲预算耗尽，立即关闭连接
				c.Close()
				return
			}
			// 解出至少一个完整帧后刷新完整帧活跃时间戳，并逐帧派发给心跳或有序业务队列
			if len(frames) > 0 {
				c.lastFrame.Store(time.Now().UnixNano())
				for _, f := range frames {
					g.dispatchFrame(c, f)
				}
			}
			// 本次读出字节数小于 4KB 缓冲长度，说明内核读缓冲已抽干，跳出循环重装 ONESHOT
			if n < len(buf) {
				break
			}
			continue // 读满 4KB 说明内核缓冲可能还有数据，继续循环读取
		}
		// 读出 0 字节且无错误代表对端发了 FIN 优雅关闭（EOF）
		if n == 0 && readErr == nil {
			c.Close()
			return
		}
		// 非阻塞读遇到 EAGAIN/EWOULDBLOCK 说明内核暂无更多数据，正常退出读循环
		if errors.Is(readErr, syscall.EAGAIN) || errors.Is(readErr, syscall.EWOULDBLOCK) {
			break
		}
		// 系统调用被信号中断，重试本次读取
		if errors.Is(readErr, syscall.EINTR) {
			continue
		}
		// 其他底层读错误（如 ECONNRESET）直接关闭连接
		c.Close()
		return
	}

	if c.closed.Load() { // 读循环过程中可能已被关闭，避免多余的 MOD 系统调用
		return
	}
	// 本轮读完后在 FDGuard 锁内重新挂载 EPOLLONESHOT（仍携带完整 64 位 connID），允许接收下次可读事件
	ev := makeConnEpollEvent(c.id)
	active, modErr := c.fdGuard.WithFD(func(fd int) error {
		return syscall.EpollCtl(epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
	})
	if active && modErr != nil { // 连接仍活跃但重挂失败，走统一关闭清理
		c.Close()
	}
}

// serveStandardTCP 以标准 Go 每连接一协程（goroutine-per-conn）模式接收并处理 TCP 连接（供 -epoll=false A/B 压测对比）。
func (g *Gateway) serveStandardTCP(ln net.Listener) error {
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		for {
			raw, err := ln.Accept() // 阻塞接收新 TCP 连接
			if err != nil {
				if g.ctx.Err() != nil { // 停机退出
					return
				}
				continue
			}
			// 关闭 Nagle 算法降低交互延迟
			if tcpConn, ok := raw.(*net.TCPConn); ok {
				_ = tcpConn.SetNoDelay(true)
			}
			// 标准模式下不直接操作裸 FD，传 0 占位
			c, err := g.registerConn(raw, 0)
			if err != nil {
				_ = raw.Close()
				continue
			}
			g.wg.Add(1) // 每条连接拉起一个独立阻塞读协程
			go g.readLoop(c)
		}
	}()
	return nil
}

// readLoop 是标准 TCP 模式下的单连接阻塞读循环，负责读取字节流、解帧与派发。
func (g *Gateway) readLoop(c *Conn) {
	defer g.wg.Done()         // 退出时递减等待组
	defer c.Close()           // 退出时确保连接幂等关闭
	buf := make([]byte, 4096) // 单连接独占 4KB 读缓冲
	for {
		// 每次读前刷新读超时，配合外层 scanFrameProgress 兜底清理僵尸连接
		_ = c.raw.SetReadDeadline(time.Now().Add(g.cfg.FrameProgressTimeout))
		n, err := c.raw.Read(buf) // 阻塞读取字节流
		if n > 0 {
			frames, decErr := c.decoder.Feed(buf[:n]) // 增量解帧
			if decErr != nil {
				return // 协议非法或预算耗尽，退出并触发 defer c.Close()
			}
			if len(frames) > 0 {
				c.lastFrame.Store(time.Now().UnixNano()) // 刷新完整帧活跃时间
				for _, f := range frames {
					g.dispatchFrame(c, f) // 派发给本地心跳或上行有序队列
				}
			}
		}
		if err != nil { // 遇到 EOF、超时或网络错误，退出读循环
			return
		}
	}
}
