//go:build linux

// 传入 -tags realbench 时使用外部服务，启动方式见 deploy/run-real-bench.ps1。
// 默认本机回环压测。两个网关和客户端在同一进程中，使用实际 TCP 和项目内存存储。
// 在项目根目录执行下列命令。无需发布端口，也不依赖外部服务。
// docker run --rm --network none --memory 5g --ulimit nofile=300000:300000 -v "${PWD}:/src:ro" -w /src golang:1.26.0-bookworm go run ./deploy/bench
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
	"io"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var dialcost, authcost atomic.Int64
var n = flag.Int("n", 100000, "connections")
var active = flag.Int("a", 10000, "active clients")
var dur = flag.Int("s", 60, "duration in seconds at 1 msg/client/s")
var base = flag.Int("base", 20, "loopback source start")
var groupSize = flag.Int("group-size", 0, "members per large group (0: private chat mode)")
var groupCount = flag.Int("group-count", 1, "number of large groups when group-size > 0")
var groupRate = flag.Int("group-rate", 100, "total group uplink messages per second")

func groupConvID(gIdx int) string { return fmt.Sprintf("g:large-%d", gIdx+1) }
func isGroupMode() bool           { return *groupSize > 0 }

var origin = time.Now()
var ids []uint64

func ticks() int64 { return time.Since(origin).Nanoseconds() }

var conns []net.Conn
var ready, fail, closed, pings, pongs, written, accepted, rejected, received, dup, invalid, writeFail, self atomic.Int64
var start, ack, dl, firstDL []atomic.Int64
var groupRecv []atomic.Int32
var pinged []atomic.Int32
var body = bytes.Repeat([]byte("chat"), 16)
var ping, _ = protocol.Encode(protocol.CmdPing, nil)
var first sync.Once

func alert(a ...any) { first.Do(func() { fmt.Println("first issue:", a) }) }

func packet(cmd uint16, x any) []byte {
	data, err := json.Marshal(x)
	if err != nil {
		panic(err)
	}
	fr, e := protocol.Encode(cmd, data)
	if e != nil {
		panic(e)
	}
	return fr.Bytes()
}

func read(c net.Conn, buf []byte) (uint16, []byte, error) {
	_, e := io.ReadFull(c, buf[:4])
	if e != nil {
		return 0, nil, e
	}
	l := int(binary.LittleEndian.Uint16(buf)) - 2
	cmd := binary.LittleEndian.Uint16(buf[2:])
	if l < 0 || l > 65535 {
		return 0, nil, fmt.Errorf("bad len %d", l)
	}
	if l > len(buf) {
		buf = make([]byte, l)
	}
	_, e = io.ReadFull(c, buf[:l])
	return cmd, buf[:l], e
}

// 相邻两个用户互发，两个网关各持有其中一端。只用收件人的回包计算送达。
func deliver(i int, m domain.Message) {
	if isGroupMode() {
		k, e := strconv.Atoi(m.ClientMsgID)
		gIdx := k % *groupCount
		if e != nil || k < 0 || k >= len(dl) || i/(*groupSize) != gIdx ||
			m.ConvID != groupConvID(gIdx) || !bytes.Equal(body, m.Payload) || m.Seq <= 0 {
			invalid.Add(1)
			alert("bad group message", i, m)
			return
		}
		cnt := groupRecv[k].Add(1)
		if cnt == 1 {
			firstDL[k].CompareAndSwap(0, ticks())
		}
		if cnt <= int32(*groupSize) {
			received.Add(1)
			if cnt == int32(*groupSize) {
				dl[k].CompareAndSwap(0, ticks())
			}
		} else {
			dup.Add(1)
		}
		return
	}
	if m.SenderID == uint64(i+1) {
		self.Add(1)
		return
	}
	k, e := strconv.Atoi(m.ClientMsgID)
	if e != nil || k < 0 || k >= len(dl) || k%*active != (i^1) ||
		m.SenderID != uint64((i^1)+1) || !bytes.Equal(body, m.Payload) || m.Seq <= 0 ||
		m.ConvID != domain.PrivateConvID(uint64(i+1), m.SenderID) {
		invalid.Add(1)
		alert("bad message", i, m)
		return
	}
	if dl[k].CompareAndSwap(0, ticks()) {
		received.Add(1)
	} else {
		dup.Add(1)
	}
}

func reader(i int, c net.Conn) {
	buf := make([]byte, 16)
	if isGroupMode() {
		if i < (*groupCount)*(*groupSize) {
			buf = make([]byte, 65536)
		}
	} else if i < *active {
		buf = make([]byte, 1024)
	}
	for {
		cmd, p, e := read(c, buf)
		if e != nil {
			closed.Add(1)
			alert(i, e)
			return
		}
		switch cmd {
		case protocol.CmdPong:
			pongs.Add(1)
			pinged[i].Add(1)
		case protocol.CmdUplinkAck:
			var a domain.UplinkAck
			if err := json.Unmarshal(p, &a); err != nil {
				invalid.Add(1)
				alert(i, err)
				continue
			}
			k, e := strconv.Atoi(a.ClientMsgID)
			if a.Code != 0 {
				rejected.Add(1)
				alert(i, a)
			} else if isGroupMode() {
				gIdx := k % *groupCount
				expectSender := gIdx*(*groupSize) + (k/(*groupCount))%(*groupSize)
				if e != nil || k < 0 || k >= len(ack) || expectSender != i || !ack[k].CompareAndSwap(0, ticks()) {
					invalid.Add(1)
					alert(i, a)
				} else {
					accepted.Add(1)
				}
			} else if e != nil || k < 0 || k >= len(ack) || k%*active != i || !ack[k].CompareAndSwap(0, ticks()) {
				invalid.Add(1)
				alert(i, a)
			} else {
				accepted.Add(1)
			}
		case protocol.CmdDownlinkPush:
			var m domain.Message
			if err := json.Unmarshal(p, &m); err != nil {
				invalid.Add(1)
				alert(i, err)
				continue
			}
			deliver(i, m)
		case protocol.CmdDownlinkBatch:
			var b domain.DownlinkBatch
			if err := json.Unmarshal(p, &b); err != nil {
				invalid.Add(1)
				alert(i, err)
				continue
			}
			for _, m := range b.Items {
				deliver(i, m)
			}
		default:
			invalid.Add(1)
			alert("cmd", cmd, string(p))
		}
	}
}

func dial(i int) error {
	t := ticks()
	addr := address(i)
	var c net.Conn
	var e error
	// 每 3 万个客户端换一个回环源地址，避免占满系统默认的临时端口范围。
	for j := 0; j < 3; j++ {
		d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, byte(*base+j), byte(2+i/30000)), Port: 10000 + (i+7000*j)%30000}, KeepAlive: -1, Timeout: time.Second * 5}
		c, e = d.Dial("tcp4", addr)
		if e == nil {
			break
		}
	}
	if e != nil {
		return e
	}
	u := ticks()
	c.SetDeadline(time.Now().Add(time.Second * 6))
	uid := uint64(i + 1)
	_, e = c.Write(packet(protocol.CmdVerifyReq, domain.VerifyReq{AppID: "gourmet", UserID: uid, DeviceID: "phone", Token: token(uid)}))
	if e != nil {
		c.Close()
		return e
	}
	cmd, b, e := read(c, make([]byte, 512))
	if e != nil {
		c.Close()
		return e
	}
	var a domain.VerifyAck
	if cmd != protocol.CmdVerifyAck || json.Unmarshal(b, &a) != nil || a.Code != 0 {
		c.Close()
		return fmt.Errorf("auth failure %v %s", cmd, b)
	}
	if err := verifyFD(i, a.ConnID, c); err != nil {
		c.Close()
		return err
	}
	dialcost.Add(u - t)
	authcost.Add(ticks() - u)
	c.SetDeadline(time.Time{})
	conns[i] = c
	ids[i] = a.ConnID
	ready.Add(1)
	go reader(i, c)
	return nil
}

func parallel(lo, hi, num int, fn func(int)) {
	var wg sync.WaitGroup
	for j := 0; j < num; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := lo + j; i < hi; i += num {
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func heart(lo, hi int) {
	t := time.Now()
	for j := lo; j < hi; j++ {
		if c := conns[j]; c != nil {
			if _, e := c.Write(ping.Bytes()); e == nil {
				pings.Add(1)
			} else {
				writeFail.Add(1)
				alert(e)
			}
		}
		if (j-lo)%2 == 1 || j == hi-1 {
			time.Sleep(time.Until(t.Add(time.Duration(j-lo+1) * 20 * time.Second / time.Duration(hi-lo))))
		}
	}
}

// 时间从写入 TCP 前开始，到本地读取并解析完整回包时结束。超出统计窗口的回包另计。
func stats(label string, arr []atomic.Int64, cut int64) {
	a := make([]int64, 0, len(arr))
	var last int64
	var ontime int
	for k := range arr {
		x := arr[k].Load()
		// Redis 核查和排序期间仍有回包。只统计观察期限内的消息。
		if x == 0 || x > cut+drainLimit.Nanoseconds() {
			continue
		}
		if x <= cut {
			ontime++
		}
		if x > last {
			last = x
		}
		a = append(a, x-start[k].Load())
	}
	if len(a) == 0 {
		return
	}
	sort.Slice(a, func(i, j int) bool { return a[i] < a[j] })
	q := func(p float64) float64 { return float64(a[int(p*float64(len(a)-1))]) / 1e6 }
	fmt.Printf("%s n=%d withinWindow=%d lastSinceEnd=%.3fms p50=%.3f p95=%.3f p99=%.3f p999=%.3f max=%.3f ms\n", label, len(a), ontime, float64(last-cut)/1e6, q(.5), q(.95), q(.99), q(.999), q(1))
}

func main() {
	flag.Parse()
	if isGroupMode() {
		if *n < 2 || *n > 100000 || *groupCount < 1 || *groupSize < 2 || (*groupCount)*(*groupSize) > *n ||
			*groupRate < 1 || *dur < 1 || *dur > 3600 || *base < 0 || *base > 250 {
			fmt.Fprintln(os.Stderr, "invalid group benchmark flags")
			os.Exit(2)
		}
	} else if *n < 2 || *n > 100000 || *active < 2 || *active > *n || *active%2 != 0 ||
		*dur < 1 || *dur > 3600 || (*active)*(*dur) > 3000000 || *base < 0 || *base > 250 {
		fmt.Fprintln(os.Stderr, "require 2 <= even active <= n <= 100000, 1..3600 seconds, at most 3000000 messages, base 0..250")
		os.Exit(2)
	}
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil || lim.Cur < uint64(2*(*n)+100) {
		fmt.Fprintln(os.Stderr, "insufficient file descriptors: use --ulimit nofile=300000:300000")
		os.Exit(2)
	}
	if isGroupMode() {
		fmt.Printf("mode=group n=%d groups=%d groupSize=%d rate=%d/s seconds=%d expectedDeliveries=%d cpu=%d requireEpoll=true\n",
			*n, *groupCount, *groupSize, *groupRate, *dur, int64(*dur)*int64(*groupRate)*int64(*groupSize), runtime.GOMAXPROCS(0))
	} else {
		fmt.Printf("n=%d active=%d seconds=%d cpu=%d requireEpoll=true\n", *n, *active, *dur, runtime.GOMAXPROCS(0))
	}
	go func() {
		for range time.Tick(time.Second) {
			if time.Since(origin) > time.Duration(*dur+1500)*time.Second {
				fmt.Println("timeout")
				os.Exit(3)
			}
		}
	}()
	backend()
	if isGroupMode() {
		setupGroups()
	}
	ids = make([]uint64, *n)
	conns = make([]net.Conn, *n)
	pinged = make([]atomic.Int32, *n)
	total := *dur * *active
	expectedRecv := int64(total)
	if isGroupMode() {
		total = *dur * *groupRate
		expectedRecv = int64(total) * int64(*groupSize)
		firstDL = make([]atomic.Int64, total)
		groupRecv = make([]atomic.Int32, total)
	}
	start = make([]atomic.Int64, total)
	ack = make([]atomic.Int64, total)
	dl = make([]atomic.Int64, total)
	// 先完成鉴权再收发消息。分批启动心跳，避免建连较慢时早期连接超时。
	for lo := 0; lo < *n; lo += 1000 {
		hi := min(lo+1000, *n)
		parallel(lo, hi, 32, func(i int) {
			if e := dial(i); e != nil {
				alert("login", e)
				fail.Add(1)
			}
		})
		if hi%5000 == 0 || hi == *n {
			report("ramp")
			div := float64((hi-1)%5000+1) * 1e6
			fmt.Printf("mean dial=%.2fms auth=%.2fms\n", float64(dialcost.Swap(0))/div, float64(authcost.Swap(0))/div)
		}
		if fail.Load() > 0 || closed.Load() > 0 {
			report("error")
			os.Exit(1)
		}
		go func() {
			for {
				heart(lo, hi)
			}
		}()
	}
	time.Sleep(time.Second)
	if !validateStart() {
		report("failed")
		os.Exit(1)
	}
	fmt.Printf("epoll verified on %d authenticated connections\n", ready.Load())
	report("begin")
	t0 := time.Now()
	tRef := ticks()
	for s := 0; s < *dur; s++ {
		if isGroupMode() {
			for r := 0; r < *groupRate; r++ {
				time.Sleep(time.Until(t0.Add(time.Second*time.Duration(s) + time.Second*time.Duration(r)/time.Duration(*groupRate))))
				id := s*(*groupRate) + r
				gIdx := id % *groupCount
				senderIdx := gIdx*(*groupSize) + (id/(*groupCount))%(*groupSize)
				p := packet(protocol.CmdUplinkMsg, domain.UplinkMsg{ClientMsgID: strconv.Itoa(id), ConvID: groupConvID(gIdx), ConvType: domain.ConvTypeGroup, ContentType: 1, Payload: body})
				start[id].Store(ticks())
				if _, e := conns[senderIdx].Write(p); e != nil {
					alert(senderIdx, e)
					writeFail.Add(1)
				} else {
					written.Add(1)
				}
			}
		} else {
			for i := 0; i < *active; i++ {
				if i%10 == 0 {
					time.Sleep(time.Until(t0.Add(time.Second*time.Duration(s) + time.Second*time.Duration(i)/time.Duration(*active))))
				}
				id := i + *active*s
				p := packet(protocol.CmdUplinkMsg, domain.UplinkMsg{ClientMsgID: strconv.Itoa(id), ConvID: domain.PrivateConvID(uint64(i+1), uint64((i^1)+1)), ConvType: domain.ConvTypePrivate, ContentType: 1, Payload: body})
				start[id].Store(ticks())
				if _, e := conns[i].Write(p); e != nil {
					alert(i, e)
					writeFail.Add(1)
				} else {
					written.Add(1)
				}
			}
		}
		if s%5 == 4 || s == 0 {
			report(fmt.Sprintf("round%d", s+1))
		}
	}
	elapsed := time.Since(t0)
	fmt.Printf("actual send period %.4fs\n", elapsed.Seconds())
	cut := tRef + int64(*dur)*1000000000
	deadline := t0.Add(time.Duration(*dur)*time.Second + drainLimit)
	report("window_end")
	audit("window_end")
	next := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && (received.Load() < expectedRecv || accepted.Load() < int64(total)) {
		if time.Now().After(next) {
			report("drain")
			audit("drain")
			next = time.Now().Add(10 * time.Second)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	report("final")
	valid := validateEnd()
	fmt.Println("valid sessions =", valid)
	stats("accepted", ack, cut)
	if isGroupMode() {
		stats("first_recipient", firstDL, cut)
		stats("full_group_fanout", dl, cut)
	} else {
		stats("recipient", dl, cut)
	}
	var minp int32 = 10000
	var live int
	for i := range pinged {
		p := pinged[i].Load()
		minp = min(minp, p)
		if p > 0 {
			live++
		}
	}
	fmt.Printf("clientsWithPong=%d minimumPongs=%d\n", live, minp)
	if !audit("final") || valid != *n || closed.Load() != 0 || received.Load() != expectedRecv || accepted.Load() != int64(total) || rejected.Load()+writeFail.Load()+invalid.Load()+dup.Load() != 0 || elapsed > time.Duration(*dur)*time.Second+100*time.Millisecond {
		os.Exit(1)
	}
}
