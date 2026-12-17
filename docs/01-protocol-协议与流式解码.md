# 模块一：Protocol 线协议与流式解码（一个字节怎么变成一帧）

> **阅读指南**：这是整个项目的第一层，也是最容易被跳过的一层。所有 2.3 万行代码最终都在处理「帧」——Gateway 读帧、Worker 解帧、Dispatcher 编码帧、SDK 拼帧。如果帧的边界、长度、生命周期没搞清楚，后面读 `procQueue`、`writeQueue`、`Enqueue` 全是雾水。
>
> 本章从 `pkg/protocol/frame.go` 的 168 行出发，回答七个问题：**为什么要自研协议 → TCP 为什么会粘包 → 帧长什么样 → 怎么从字节流里切出来 → 边界怎么防 → 缓冲怎么管 → 出错会怎样**。
>
> 第一章、第二章大量参考 Plato 讲义《消息协议设计》两章，用于回答「为什么不用 MQTT/WebSocket/Protobuf」和「为什么 TCP 可靠还不够」这两个面试必问题；第三到第八章是对本项目 `StreamDecoder` 的逐行拆解。

涉及文件：[pkg/protocol/frame.go](../pkg/protocol/frame.go) · [pkg/protocol/request_id.go](../pkg/protocol/request_id.go) · [pkg/protocol/frame_test.go](../pkg/protocol/frame_test.go)

---

## 0. 一句话定位

`pkg/protocol` 只做两件事，不依赖项目里任何其他包：

1. **定义线协议**：`[2B Len][2B Cmd][Payload]`，以及全部 22 个命令字常量。
2. **提供流式解码器**：把无边界、会拆会粘的 TCP 字节流，切成一个个完整的 `Frame`。

它不知道什么是 Session、什么是消息、什么是会话——**纯粹的字节 ↔ 结构体转换层**。这是它能被所有进程（Gateway / State / Worker / Login / SDK）共用的原因。

---

## 一、为什么要自定义协议

> 本节观点大量参考 Plato 讲义《第 2 章 消息协议设计（一）：基本协议》，并结合本项目实际选型做对照。

### 1.1 IM 协议是三层独立决策，不是一件事

Plato 讲义把 IM 协议纵向拆成三层：

| 层 | 职责 | 本项目选择 | 备选 |
|---|---|---|---|
| **应用层** | 消息怎么组织、怎么分帧 | 自研二进制 LTV + JSON 载荷 | Protobuf、XML、纯文本 |
| **安全层** | 加密、鉴权 | 不做，依赖 L7 负载均衡 TLS 终止 | TLS、固定加密、一人一密、一次一密 |
| **传输层** | 可靠传输 | TCP | UDP、QUIC |

关键认知：**这三层可以独立选**。选 TCP 不代表必须用 Protobuf，用 JSON 也不代表帧头不能是二进制。本项目就是「TCP + 二进制帧头 + JSON 载荷」的混合方案。

Plato 原文的选型：

> 对于传输层，我们选择 TCP 协议，安全层选择 TLS 协议，应用层选择 **自研二进制协议 + 开源序列化协议**。

### 1.2 九条评估标准，逐条对照本项目

Plato 列了 9 条评估标准，这是判断「该不该自研」的清单：

| 标准 | 含义 | 本项目的实际取舍 |
|---|---|---|
| **性能** | 传输效率，降低端到端延迟 | ✅ 4 字节帧头，无额外解析层 |
| **兼容** | 前后兼容 | ⚠️ **无版本字段**，改帧结构必须全量升级 |
| **存储** | 减小消息包大小 | ✅ 帧头 4B（Plato 是 14B）｜⚠️ 但 payload 层 JSON 比 Protobuf 大 1.7–2.5 倍（见 1.7） |
| **计算** | 降低编解码 CPU | ⚠️ `Unmarshal` 实测 960ns/帧，比 Protobuf 慢 5–8 倍；换来零 protoc 工具链 |
| **网络** | 减少带宽消耗 | ⚠️ 2B 长度字段省了头部；但 JSON 的字段名每帧重复传输，整体仍比 Protobuf 大 |
| **安全** | 防协议被破解 | ⚠️ 依赖 LB 做 TLS，协议本身无加密 |
| **迭代** | 灵活扩展 | ⚠️ 新增 `Cmd` 容易，改帧结构极难 |
| **通用** | 跨平台接入 | ✅ JSON 天然跨语言，客户端不需要 `.proto` 代码生成 |
| **可读** | 易理解、方便调试 | ✅ `tcpdump` 抓包能直接看懂 payload |

**结论**：本项目在「通用 / 可读 / 计算成本」上占优，在「兼容 / 网络效率」上有明确欠账。这不是疏忽，是选择了「快速迭代优先」。

### 1.3 开源协议为什么不够用

Plato 讲义对几个开源方案的点评，以及本项目的视角：

| 方案 | Plato 讲义评价 | 本项目视角 |
|---|---|---|
| **XML / SIMPLE** | 文本协议，压缩率低，占用带宽；解析 DOM 极耗时，性能极差 | 已淘汰，只在邮箱类应用可见 |
| **WebSocket** | 字符流协议，压缩率差浪费带宽；建立和重连都很慢；数据帧格式定制化能力较差，信息有冗余 | H5 场景可用，原生客户端不划算 |
| **MQTT** | 太过抽象 / 通用，可读性差；「仅是一个模型，跟自研没什么区别」 | IoT 场景合适，IM 语义不够 |
| **HTTP 短连接** | 每次请求建连，不适合服务端主动推送 | 只能做登录、拉历史，做不了实时推送 |

**核心矛盾**：通用协议无法承载 IM 特有的语义——会话内 `seq`、多端同步、已读位点、撤回、大群扇出。这些语义要么塞进 payload（那本质上就是自研），要么协议层不支持（那功能就做不了）。

Plato 的结论：

> 如果团队小，团队技术在 IM 上积累不够，可以考虑使用 MQTT + HTTP 短连接的实现。反之可以考虑自己设计和实现私有协议 + Protobuf。

### 1.4 为什么是 TCP，不是 UDP / QUIC

Plato 原文：

> TCP 协议保障了消息可靠地传送到网关服务上，相对于 UDP 来说少处理很多 bad case，简化开发成本，同时可以通过在业务层实现断线重连等弱网优化手段，来应对弱网环境 TCP 频繁断链的情况。

三点补充：

1. **UDP 要自己实现重传、拥塞控制、分片重组**——相当于重写半个 TCP，而收益（省掉握手 RTT）在长连接场景几乎为零。
2. **QUIC 解决了 TCP 的队头阻塞**，但 IM 单条消息只有几百字节，队头阻塞不敏感；且 UDP 在部分企业网络被限速或阻断，运维成本高。
3. **TCP 的「可靠」只到内核缓冲区**——这一点极其重要，见 2.5 节。

### 1.5 为什么 TLS 不放在 Gateway 做

Plato 原文：

> 如果在 gateway server 上实现，由于 TLS 的握手 / 加解密都是 CPU 密集型操作，极端情况下会拉高 gateway server 的 CPU 使用率使其造成性能抖动，为此我们选择在 **L7 层负载均衡器上实现 TLS 终止**。

代价是多一跳转发，解法是 TLS 加速卡（Intel QAT）。

本项目完全遵循这个思路：`internal/gateway` 里**没有任何 TLS 代码**，`net.Listen("tcp", ...)` 直接监听明文。它假设前面有 LB 做 TLS 终止。这也是为什么 `Gateway.Addr()` 返回的地址可以直接给客户端——客户端连的是 LB，不是 Gateway 本身。

### 1.6 自研协议要付的代价（必须诚实）

| 代价 | 具体表现 | 后果 |
|---|---|---|
| **无版本字段** | 帧头只有 `Len` + `Cmd`，没有 `Version` | 改帧结构必须全量升级客户端，做不到灰度 |
| **无 CRC 校验** | 依赖 TCP 校验和 | TCP 只能发现传输错误，发现不了应用层 bug 造成的脏数据 |
| **JSON 冗余** | 字段名每帧重复传输，`[]byte` 还要 base64 | 同结构下比 Protobuf 大 1.7–2.5 倍（实测）；base64 只占差额的 10–37%，主因是 key 重复 |
| **无强 schema** | 没有 `.proto` 那种编译期契约 | 字段改名靠约定，跨团队容易踩坑 |
| **无可变头** | Plato 有 `varHeadLen` 支持扩展元数据 | 想加「trace_id / 压缩标志」只能塞 payload |

这些在「内部系统 + 快速迭代」场景可接受，在「开放平台 + 长周期兼容」场景就是隐患。**选型没有对错，只有场景匹配。**

### 1.7 为什么 payload 是 JSON 而不是 Protobuf

这是 1.2「计算」「存储」两条标准的深挖，也是面试高频追问。

先说一个容易被忽略的事实：**这个项目是全栈 JSON，不只是公网 payload。**

`internal/rpcx/codec.go` 把 gRPC 的默认 Protobuf 编解码器整个换掉了：

```go
// jsonCodec 为真实 HTTP/2 gRPC 传输层提供零 protoc 依赖的编解码器
func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (jsonCodec) Name() string                       { return codecName }   // "shipim-json"

// NewGRPCServer 创建使用 ShipIM gRPC 编解码器的真实 HTTP/2 gRPC 服务端
func NewGRPCServer(opts ...grpc.ServerOption) *grpc.Server {
	allOpts := append([]grpc.ServerOption{
		grpc.ForceServerCodec(jsonCodec{}),   // ← 强制 JSON，不用 Protobuf
	}, opts...)
	return grpc.NewServer(allOpts...)
}
```

`api/proto/shipim.proto` 里定义了 `UplinkMsg`、`UplinkAck`、`SyncAck` 等 message，但仓库里**没有任何 `.pb.go` 生成文件**。这份 proto 是**契约文档**——用 proto 语法写接口定义比写 Markdown 表格精确，但它不参与编译。

#### 代价有多大：实测

同一个 `UplinkMsg` 结构，两种编码的体积：

| 场景 | payload 原始 | Protobuf | JSON | 倍数 |
|---|---|---|---|---|
| 纯文本短消息（"在吗"） | 17 B | **50 B** | **124 B** | 2.48x |
| 群聊 @ 提醒（40 字中文 + 2 个 at） | 79 B | **119 B** | **235 B** | 1.97x |
| 图片 URL 消息（含 4 个元数据字段） | 117 B | **156 B** | **262 B** | 1.68x |

CPU 侧（Go 1.26 / amd64 / 本机实测）：

| 操作 | 耗时 | 分配 |
|---|---|---|
| `json.Unmarshal` → `UplinkMsg` | **960 ns** | 368 B / 8 次 |
| `json.Marshal` ← `UplinkMsg` | **190 ns** | 224 B / 2 次 |

Protobuf 生成代码通常在 100–200 ns / 1–2 次分配量级，即**快 5–8 倍**。

**这里有个值得算的账**：帧头为了省 2 字节，把长度字段从 4B 压到 2B（1.2「存储」）。但同一帧里，JSON 相对 Protobuf 多花了 74 字节。**帧头省下的，payload 全吐回去还倒贴 37 倍。**

#### 那为什么还是 JSON

**① 一套结构贯穿全栈**

`domain.UplinkMsg` 这一个 struct 同时是：公网长连接的 payload 载体（gateway 里 `json.Unmarshal`）、内部 gRPC 的请求体（`jsonCodec` 直接编解码）、日志与埋点的可读输出。

换成 Protobuf 就要维护 `.proto` 定义 + 生成代码 + Go struct 三份，边界处还要转换。**改一个字段动三处，且必须同步发版。**

**② 零 protoc 工具链**

`git clone && go build ./...` 直接能跑。CI 不需要 `protoc`、`protoc-gen-go`、`protoc-gen-go-grpc` 三件套，也不用担心生成代码与插件版本错配。对内部系统，这是被严重低估的长期维护税。

**③ payload 在服务端是不透明字节（最关键的一条）**

翻遍 `msgcore` / `transfer` / `conv`，服务端对 payload 只做三件事，**没有一处解析它的内部结构**：

```go
// msgcore/service.go:114 —— 只限长，不看内容
if len(req.Payload) > MaxUplinkPayloadBytes { ... }   // 42 KiB

// msgcore/service.go:887 —— 字符串级敏感词替换，不解析 JSON
func (s *Service) filterSensitive(in []byte) []byte {
	str := string(in)
	for _, w := range s.banned {
		if strings.Contains(str, w) {
			str = strings.ReplaceAll(str, w, "***")
		}
	}
	return []byte(str)
}

// conv/dispatcher.go:1211 —— 取前 48 字节做会话摘要，不解析 JSON
func makeBrief(m domain.Message) string {
	s := string(m.Payload)
	if len(s) > 48 {
		return s[:48] + "..."
	}
	return s
}
```

既然服务端不解析，**payload 用什么格式对服务端就是零成本**——既不承担解析开销，也不承担 schema 演进成本。

而 JSON 在这里反而有一个被低估的优势：**字节级可编辑**。`filterSensitive` 直接在原始字节上 `strings.ReplaceAll`，改完仍是合法 JSON。换成 Protobuf，同样的事要 `Unmarshal` 出 `text` 字段 → 改字符串 → 再 `Marshal`，而 varint 的 length-delimited 前缀意味着**长度变了还要重算外层长度**。一行 `ReplaceAll` 变成十几行。

**④ payload 是多态的，Protobuf 会逼你在协议层穷举**

`content_type` 决定 payload 的内部结构：1=文本、2=图片、3=自定义（红包）、4=撤回控制……

用 Protobuf 只有两条路：
- `oneof`：每加一种消息类型都要改 `.proto`、重新生成、**所有客户端一起升级**
- `google.protobuf.Any`：多一层 `type_url` 包装，且仍要注册全部类型

JSON 天然多态：服务端根本不看，客户端按 `content_type` 自己解。**新增一种消息类型，服务端零改动、零发版。**

对「客户端版本碎片化严重」的 IM 场景，这一条几乎是一票否决。

#### 什么时候必须换成 Protobuf

给一个可算的边界。以纯文本短消息为例，每帧省 74 B / 800 ns：

| 消息速率 | 省下的带宽 | 省下的 CPU |
|---|---|---|
| 1 万帧/秒 | 0.74 MB/s（≈ 6 Mbps） | 0.008 核 |
| 10 万帧/秒 | 7.4 MB/s（≈ 60 Mbps） | 0.08 核 |
| 100 万帧/秒 | 74 MB/s（≈ 600 Mbps） | 0.8 核 |

**结论**：CPU 从来不是理由——10 万帧/秒才省 0.08 核。真正的驱动力是**带宽成本**，而带宽要到「百万帧/秒 + 流量按 GB 结算」才真正痛。

如果真要换，正确顺序是：

1. **先换内部 gRPC**：把 `codec.go` 换成 Protobuf。内部无客户端升级问题，收益立刻拿到，风险可控。
2. **公网帧头不动**：4B LTV 已经是最优解，只在 payload 层引入编码标志位——但这要占用 `Cmd` 高位或新增字段，属破坏性变更。
3. **或者更省事**：先开 per-message 压缩（zstd/gzip）。JSON 的 key 高度重复，压缩率极好，通常能把 2.5x 压到 1.2x 以内，成本远低于换协议。

#### 面试怎么答（30 秒版）

> 我们全栈用 JSON，包括内部 gRPC 的自定义 codec，`proto` 文件只当契约文档、不生成代码。代价是同结构下比 Protobuf 大 1.7–2.5 倍、CPU 慢 5–8 倍，这个账我们算过。
>
> 但 payload 在服务端是**不透明字节**——只做限长、字符串级敏感词替换、截断摘要，从不解析内部结构。所以序列化格式对服务端零成本，JSON 的「松散」反而让敏感词过滤一行 `ReplaceAll` 搞定，换 Protobuf 要 Unmarshal-改-Marshal 三步。
>
> 更重要的是 payload 多态，`content_type` 决定结构。Protobuf 要用 `oneof`，每加一种消息类型所有客户端都得升级；JSON 服务端根本不看，新增类型零发版。
>
> 什么时候换？CPU 永远不是理由，10 万帧/秒才省 0.08 核。真正驱动力是带宽，到百万帧/秒才值得动手，而且第一步应该先换内部 gRPC，公网帧头不动。

---

## 二、TCP 粘包 / 拆包：面试最高频的问题

### 2.1 根因：TCP 是字节流，不是消息流

TCP 只保证「字节按序到达」，**不保证「发送方 Write 一次 = 接收方 Read 一次」**。

Plato 讲义描述的四种形态（发送方发了 p1、p2 两个包）：

```
发送方 Write：      [==== p1 ====][==== p2 ====]

接收方 Read 可能看到（四种情况）：
  ①  [== p1 前半 ==]                          ← p1 只到了一部分
  ②  [== p1 后半 ==][== p2 前半 ==]            ← 拆包 + 混合
  ③  [== p2 后半 ==]                          ← p2 只到了一部分
  ④  [==== p1 ====][==== p2 ====]             ← 合并成一次
```

本质是：**发送方的 Write 边界和接收方的 Read 边界完全无关**。内核的 TCP 缓冲区会按 MSS 切分、按到达时机交付，应用层看到的是一段连续字节，没有任何「包」的概念。

### 2.2 三种解决思路

| 思路 | 做法 | 致命问题 |
|---|---|---|
| **固定长度** | 每条消息定长（如 512B） | 消息天然变长：心跳 4B、批量推送 27KB。定长了浪费带宽，定短了装不下 |
| **分隔符** | 用 `\n` 或 `\0` 结尾 | **二进制不安全**：payload 里出现分隔符就破帧。用户发一条带换行的消息就能打挂协议 |
| **长度前缀** | 头部写明本帧长度 | 需要自己处理半包累积 ← **本项目选这个** |

LTV（Length-Type-Value）就是长度前缀法。它是唯一同时满足「变长 + 二进制安全 + 可流式解析」的方案。

### 2.3 Plato 讲义里的朴素解码器：一个值得对照的反面教材

讲义给出的解码器伪代码：

```go
// 从无尽的流中解码数据
func Accept() {
    buf := make([]byte, 14)
    for conn.Read(buf) {
        msg.fixedHeader.version    = buf[0]
        msg.fixedHeader.msgType    = buf[1]
        msg.fixedHeader.msgLen     = bytesTouint32(buf[2:6])
        msg.fixedHeader.varHeadLen = bytesTouint32(buf[6:10])
        msg.fixedHeader.crc32Sum   = bytesTouint32(buf[10:14])

        varHeadBuf := make([]byte, msg.fixedHeader.varHeadLen)
        conn.Read(varHeadBuf)          // ← 假设一次读满
        msg.varHeader = pb.Data(varHeadBuf)

        bodyBuf := make([]byte, msg.FixedHeader.msgLen)
        conn.Read(bodyBuf)             // ← 同样假设
        msg.msgBody = pb.Data(bodyBuf)
    }
}
```

这段伪代码有**三个 bug**，正好对应粘包/拆包的三类错误：

1. **`for conn.Read(buf)` 忽略了返回值 `n`**。当 `n < 14` 时，`buf[10:14]` 里是**上一次读的残留数据**，长度字段会读出垃圾值。
2. **`conn.Read(varHeadBuf)` 不保证读满**。TCP 可能只交付 3 字节，剩下 `varHeadLen-3` 字节是零值，Protobuf 反序列化会失败或读出脏数据。
3. **`conn.Read(bodyBuf)` 同理**。这是最隐蔽的——它可能「成功」返回，但只填了半个 body。

最小修复是用 `io.ReadFull`：

```go
if _, err := io.ReadFull(conn, buf); err != nil { return err }
```

但即使这样仍然无法高效处理「一次 Read 里有多条消息」——`io.ReadFull` 读满一条就返回，剩下的字节留在内核缓冲区，下次 `Read` 才拿到。功能上能跑，但**每帧至少一次 syscall**，在 20 万连接下这是可观的开销。

### 2.4 本项目的做法：累积缓冲 + 循环切帧

`StreamDecoder` 用一块滑动窗口同时解决拆包和粘包（完整实现见第四章）：

```go
d.buf = append(d.buf, incoming...)     // 累积本次读到的字节
for len(d.buf)-offset >= LengthFieldSize {
    frameLen := ...                     // 读长度
    if len(d.buf)-offset < total {
        break                           // 切不完整 → 留着等下次
    }
    // 切出一帧
    offset += total
}
copy(d.buf, d.buf[offset:])             // 残余搬到头部
```

四个方案的正面对比：

| 维度 | Plato 朴素版 | `io.ReadFull` 版 | **ShipIM `StreamDecoder`** |
|---|---|---|---|
| 半包处理 | ❌ 假设读满，会读脏数据 | ✅ 自动循环读满 | ✅ 累积缓冲，切不完整就保留 |
| 粘包处理 | ⚠️ 靠下次 `Read` 自然消化 | ⚠️ 剩余字节留内核缓冲 | ✅ **一次 Feed 切出所有完整帧** |
| syscall 次数 | 每帧 ≥ 1 次 | 每帧 ≥ 1 次 | **每次 Read 可处理多帧** |
| 长度合法性校验 | ❌ 无 | ❌ 无 | ✅ 两道边界（见第五章） |
| 阻塞模型 | 阻塞式 `Read` | 阻塞式 `Read` | ✅ 非阻塞，适配 epoll reactor |
| 内存控制 | ❌ 每帧 `make` 新缓冲 | ❌ 每帧 `make` | ✅ 单块缓冲复用 + 容量回收 |

### 2.5 更狠的追问：TCP 可靠 ≠ 业务可靠

这是 Plato 第 3 章的开篇问题，也是面试里区分「背过八股」和「真做过」的分水岭：

> 客户端 A 发送 msg1 和 msg2 给服务端，msg1 和 msg2 在一个 TCP 连接上到达服务端。然后呢？

三个反例（全部来自 Plato 讲义）：

| 反例 | 过程 | 结果 |
|---|---|---|
| **进程崩溃** | 字节已到内核缓冲区，但应用层还没处理，进程崩了 | 客户端认为已送达，服务端业务层无感知 → **消息丢失** |
| **多线程乱序** | msg1、msg2 解析后交给两个线程，msg2 先落库、先发给 B | **消息乱序** |
| **部分失败** | msg1 存储失败，msg2 存储成功先发给 B | **丢失 + 乱序** |

Plato 的结论一句话：

> **底层可靠不等于上层可靠，底层一致不等于上层一致。**

所以协议层必须自己承载可靠性语义，这就是为什么本项目定义了这么多 ID 和确认帧：

| 性质 | 协议层手段 | 本项目字段 / 帧 |
|---|---|---|
| **可达** | ACK + 超时重试 | `CmdUplinkAck`、`CmdDownlinkAck` |
| **幂等** | 去重键（重试保持不变） | `client_msg_id` |
| **有序** | 会话内单调递增序号 | `seq`（Transfer 分配，见模块六） |
| **唯一** | 全局唯一 ID | `server_msg_id`（雪花） |

这也是 `UplinkAck` 要同时回两个 ID 的原因：

```go
type UplinkAck struct {
	Code        int32  `json:"code"`
	Message     string `json:"message"`
	ClientMsgID string `json:"client_msg_id"`  // 让客户端知道「哪条消息被确认了」
	ServerMsgID int64  `json:"server_msg_id"`  // 让客户端知道「服务端给它分配了什么身份」
}
```

**面试时如果只能记住一句话**：TCP 保证的是「字节不丢不乱」，不是「消息不丢不乱」。后者要靠应用层协议自己设计。

---

## 三、LTV 帧格式：三个字段定生死
### 3.1 结构
```
+--------+--------+----------------------+
| 2B Len | 2B Cmd |      Payload (N B)   |
+--------+--------+----------------------+
   ↑ 小端              ↑ 变长，通常是 JSON
   └── Len 的值 = 2 + len(Payload)，含 Cmd 字段
```

```go
const (
	LengthFieldSize = 2                          // 帧长度字段字节数（数值含 2 字节 Cmd）
	CmdFieldSize    = 2                          // 命令字字段字节数
	HeaderSize      = LengthFieldSize + CmdFieldSize // 固定帧头 4 字节
	MaxFrameSize    = 64*1024 - 1                // 单帧硬上限 64KiB-1，防恶意长度字段打爆内存
)

// Frame 表示从字节流中完整解码出的一帧 LTV 业务消息。
type Frame struct {
	Cmd     uint16
	Payload []byte
}
```

**注意 `Len` 的语义**：它**包含** `Cmd` 那 2 字节，但**不包含自己**那 2 字节。所以：

```
整帧字节数 total = LengthFieldSize + frameLen = 2 + frameLen
Payload 字节数   = frameLen - CmdFieldSize   = frameLen - 2
```

这个「Len 含 Cmd 不含自己」的约定，是后面所有越界判断的基础。**记错了就会在 `payloadLen` 上差 2 字节。**

### 3.2 为什么是 2 字节长度，而不是 4 字节
这是一个**用上限换带宽**的决定。

| 方案 | 单帧上限 | 每帧头部开销 | 最小心跳帧 |
|---|---|---|---|
| 2B Len | 64 KiB - 1 | 4 B | **4 B**（`Len=2` + `Cmd`，无 payload） |
| 4B Len | 4 GiB | 6 B | 6 B |

IM 场景里心跳是最高频的报文——20 万连接 × 每 30 秒一次 ≈ **6700 帧/秒**。每帧省 2 字节，一天省 **1.1 GB** 出口流量。这个节省是**绝对量**，与心跳帧本身多大无关。

代价也很真实：**单帧硬顶 64 KiB**。这个限制在代码里留下了明显的痕迹：

```go
// dispatcher.go：单帧下行预算，比协议上限留 4KiB 余量
maxDownlinkFrameBudget = 60 * 1024

// gateway.go：响应编码失败时降级返回错误码，而不是发送超大帧
ack := biz.HandleSync(g.ctx, sess, req)
reply(protocol.CmdSyncAck, ack, domain.SyncAck{
	Code: 500, Message: "sync response exceeds max LTV frame size", ConvID: req.ConvID,
})
```

`HandleSync` 必须自己控制分页大小（`UntilSeq` 固定高水位 + `< 60KiB` 预算），否则历史消息一多就会编码失败。**协议的上限，变成了业务层必须遵守的约束**。

### 3.3 为什么不用 `\n` 分隔，也不用固定长度
| 方案 | 问题 |
|---|---|
| `\n` 分隔 | Payload 是 JSON，用户发一条带换行的多行消息，协议就破了。二进制不安全 |
| 固定长度 | Payload 天然变长：心跳 4 字节、文本消息 150 字节、图片消息 775 字节、批量推送 27 KB。定长了要么浪费带宽，要么装不下 |
| **LTV** | 变长 + 二进制安全 + 可流式解析，三者兼得 |

LTV 是唯一同时满足这三个条件的方案，代价就是必须自己处理「粘包 / 半包」。

### 3.4 实测：典型帧到底多大
把 `domain` 里的结构体做 JSON 序列化，加上 4 字节帧头（`Payload` 是 `[]byte`，JSON 会做 base64，体积膨胀 4/3）：

| 帧类型 | 典型内容 | 整帧体积 |
|---|---|---|
| `CmdPong` | 无 payload（协议允许的最小帧） | **4 B** |
| `CmdPing` | 带 `request_id`（本项目 SDK 的实际用法） | **28 B** |
| `CmdUplinkMsg` | 文本消息「晚上8点打BOSS」 | **151 B** |
| `CmdVerifyReq` | app_id + user_id + device_id + token(180B) | **268 B** |
| `CmdDownlinkPush` | 单条消息推送 | **282 B** |
| `CmdUplinkMsg` | 图片消息（payload 500B） | **775 B** |
| `CmdDownlinkBatch` | 批量 20 条文本 | **5.6 KB** |
| `CmdDownlinkBatch` | 批量 100 条文本 | **27.9 KB** |

**注意心跳的两种形态**，很容易混淆：

```go
// 形态一：payload 为 nil → 4 字节
pong, _ := Encode(CmdPong, nil)
// hex = 02 00 | 02 00
//       Len=2   Cmd=2 (Pong)     ← 只有 4 字节，协议允许的最小帧

// 形态二：带 request_id → 28 字节
raw := []byte(`{"request_id":123456789}`)   // 24 字节 JSON
ping, _ := Encode(CmdPing, raw)
// hex = 1a 00 | 01 00 | 7b 22 72 65 71 ...
//       Len=26  Cmd=1     {"request_id":123456789}
```

服务端两种都支持：

```go
// gateway.go dispatchFrame
case protocol.CmdPing:
	if id := protocol.RequestID(f.Payload); id != 0 {
		g.replyJSON(c, protocol.CmdPong, struct{}{}, nil, id)   // 带回同一个 request_id
	} else if pong, err := protocol.Encode(protocol.CmdPong, nil); err == nil {
		_ = c.Enqueue(pong)                                     // 裸 4 字节 pong
	}
```

但**本项目的 SDK 走的是形态二**：`request()` 封装无条件注入 `request_id`（`client.go:504` 的 `MarshalReply(body, id)`），所以使用示例的 9 位请求 ID 时，SDK 的 `Ping()` 发 28 字节；实际长度随请求 ID 的位数变化。形态一（4 字节）只适用于「不关心 pong 配对、纯保活」的极简客户端。

这组数据在第四章会用到——它直接决定了缓冲区的初始容量和回收阈值。

---

## 四、StreamDecoder：把字节流切成帧
### 4.1 为什么需要它
TCP 是**字节流**，不是消息流。`syscall.Read(fd, buf)` 返回多少字节，和发送方 `Write` 了几次**毫无关系**：

```
发送方 Write 4 次：  [帧1][帧2][帧3][帧4]

接收方 Read 可能看到：
  第 1 次：  [帧1 完整][帧2 的前半]              ← 半包
  第 2 次：  [帧2 的后半][帧3][帧4][帧5 的前 1B]  ← 粘包 + 半包
  第 3 次：  [帧5 的剩余部分]                     ← 半包
```

所以需要一个**有状态**的解码器：记住上次没切完的残余字节，和这次新读到的拼起来再切。

```go
// StreamDecoder 面向 TCP 字节流执行"非阻塞增量"LTV 解码，解决粘包与拆包问题。
// 专为 Linux EPOLLONESHOT 事件循环设计：遇到半包时保留尾部字节并立即返回，绝不阻塞工作协程。
type StreamDecoder struct {
	buf     []byte // 跨多次 syscall.Read 保留的未完整解码残余字节
	maxSize int    // 单帧长度硬上限
}
```

「绝不阻塞」是关键词：`Feed` 必须能**立刻返回**，不能等数据。因为 epoll reactor 的 worker 是共享的，一个连接卡住会拖累一整批连接。

### 4.2 Feed 全貌
下面为了讲解加了 ①~⑧ 编号标记，**代码逻辑与源码完全一致**（编号只是注释）：

```go
func (d *StreamDecoder) Feed(incoming []byte) ([]Frame, error) {
	// ① 把本次读到的字节追加到残余缓冲后面
	if len(incoming) > 0 {
		d.buf = append(d.buf, incoming...)
	}
	var frames []Frame
	offset := 0

	// ② 循环切帧：只要剩余字节够读长度字段就继续
	for len(d.buf)-offset >= LengthFieldSize {
		frameLen := int(binary.LittleEndian.Uint16(d.buf[offset : offset+LengthFieldSize]))

		// ③ 边界一：长度装不下 Cmd 字段 → 流已错位
		if frameLen < CmdFieldSize {
			return frames, fmt.Errorf("%w: %d < %d", ErrInvalidFrameLen, frameLen, CmdFieldSize)
		}
		// ④ 边界二：长度超过上限 → 拒绝，防无界增长
		if frameLen > d.maxSize {
			return frames, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, frameLen, d.maxSize)
		}

		total := LengthFieldSize + frameLen
		// ⑤ 半包：字节没收齐，退出等下次读事件
		if len(d.buf)-offset < total {
			break
		}

		cmd := binary.LittleEndian.Uint16(d.buf[offset+LengthFieldSize : offset+HeaderSize])
		payloadLen := frameLen - CmdFieldSize
		// ⑥ 拷贝独立 Payload，避免业务层异步引用底层滑窗切片导致数据被后续读覆盖
		payload := make([]byte, payloadLen)
		copy(payload, d.buf[offset+HeaderSize:offset+total])
		frames = append(frames, Frame{Cmd: cmd, Payload: payload})

		offset += total   // ⑦ 步长 = 一整帧
	}

	// ⑧ 把没消费完的尾部搬到头部，复用底层数组
	if offset > 0 {
		rem := len(d.buf) - offset
		if rem == 0 {
			d.buf = d.buf[:0]
			if cap(d.buf) > 16*1024 {
				d.buf = make([]byte, 0, 1024)
			}
		} else {
			copy(d.buf, d.buf[offset:])
			d.buf = d.buf[:rem]
		}
	}
	return frames, nil
}
```

### 4.3 最容易读错的地方：循环是「整帧」步进，不是「2 字节」步进
因为循环条件里出现了 `LengthFieldSize`（=2），非常容易误以为「每次读 2 字节往前爬」。**不是。**

同一个 `LengthFieldSize` 在四个位置扮演三种角色：

| 位置 | 角色 | 含义 |
|---|---|---|
| ① 循环条件 `>= LengthFieldSize` | **最低门槛** | 少于 2 字节，连长度字段都读不出来，不必进循环 |
| ② `d.buf[offset : offset+LengthFieldSize]` | **字段宽度** | 这 2 字节就是本帧的「长度字段」 |
| ③ `total := LengthFieldSize + frameLen` | **帧头开销** | 长度字段自己占的 2 字节也算进整帧 |
| ④ `offset += total` | **步长** | ← 真正前进的距离，是一整帧 |

**走一遍具体例子**：缓冲区 36 字节，装着 `[帧1: 12B][帧2: 22B][帧3: 只剩 2B]`

| 迭代 | `len-offset` | 读出 `frameLen` | `total` | 判断 | 动作 |
|---|---|---|---|---|---|
| 1 | 36 | 10 | 12 | 36 ≥ 12 ✓ | 切出 8B payload，`offset = 12` |
| 2 | 24 | 20 | 22 | 24 ≥ 22 ✓ | 切出 18B payload，`offset = 34` |
| 3 | 2 | 5 | 7 | 2 < 7 ✗ | **break**，`rem = 2` 留待下次 |

36 字节只循环了 **3 次**，不是 18 次。

**为什么门槛必须是 `>= 2` 而不是 `>= 1`**：剩 1 字节时执行 `d.buf[offset:offset+2]` 会**切片越界 panic**。门槛必须 ≥ 2 才安全。

**为什么不用 `>= HeaderSize`（4）**：也可以，但没必要。剩 3 字节时虽然读不出完整帧头，但**能读出长度**；读出来发现 `total > 3`，直接 `break`，结果完全一样。用 2 是「最小安全值」。

**为什么不可能死循环**：`total = 2 + frameLen ≥ 2 + 2 = 4`（有边界③保证）。所以 `offset` 每轮至少前进 4 字节，严格单调递增。

### 4.4 尾部搬迁：为什么要 `copy` 到头部
切完帧后，`d.buf[0:offset]` 是已经消费过的死数据，`d.buf[offset:]` 是有效残余。如果每次都 `d.buf = d.buf[offset:]`，底层数组的起点会一直右移，`append` 时无法复用左侧空间，导致**频繁重新分配**。

```go
copy(d.buf, d.buf[offset:])   // 把有效数据搬到数组头部
d.buf = d.buf[:rem]           // 逻辑长度收缩到实际有效字节数
```

这是标准的「滑动窗口回填」做法。代价是每次 `Feed` 一次 `memmove`，但残余通常只有几十字节，成本远低于重新分配。

---

## 五、三个边界判断：每一个都在防一种崩溃
### 5.1 `frameLen < CmdFieldSize` —— 防负数长度 panic
```go
if frameLen < CmdFieldSize {
	return frames, fmt.Errorf("%w: %d < %d", ErrInvalidFrameLen, frameLen, CmdFieldSize)
}
```

如果 `frameLen = 0`，下一行会算出：

```go
payloadLen := frameLen - CmdFieldSize   // 0 - 2 = -2
payload := make([]byte, payloadLen)     // panic: makeslice: len out of range
```

**所以这个判断防的是 `make` 负数长度导致的 panic，不是死循环。**

这点值得强调，因为很容易想当然。实测（`frameLen` 为 0 / 1 / 2 三种输入）：

| 输入 | 结果 |
|---|---|
| `frameLen = 0` | `err = 非法帧长度: 0 < 2`，**不 panic** |
| `frameLen = 1` | `err = 非法帧长度: 1 < 2`，**不 panic** |
| `frameLen = 2`（空 payload，合法） | `err = nil`，但因缺 Cmd 字段仍是半包，`BufferedLen = 2` |

至于死循环：`total ≥ 4` 保证了 `offset` 永远前进，**数学上不可能死循环**。

### 5.2 `frameLen > d.maxSize` —— 防无界分配
```go
if frameLen > d.maxSize {
	return frames, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, frameLen, d.maxSize)
}
```

2 字节长度字段本身已经限死了 65535，为什么还要判断？

因为 `NewStreamDecoder(maxSize)` **允许上层传入更小的上限**：

```go
func NewStreamDecoder(maxSize int) *StreamDecoder {
	if maxSize <= CmdFieldSize || maxSize > MaxFrameSize {
		maxSize = MaxFrameSize
	}
	return &StreamDecoder{
		buf:     make([]byte, 0, 1024),
		maxSize: maxSize,
	}
}
```

这个参数化设计让调用方可以按业务收紧上限（比如只允许 8KB 帧），防止攻击者用一个合法的 65535 长度字段反复触发 `append` 扩容。当前项目里所有调用点都传 `MaxFrameSize`，但接口留了口子。

### 5.3 判断顺序：两个校验必须在 `make` 之前
```go
frameLen := ...
if frameLen < CmdFieldSize { return err }   // ① 先校验
if frameLen > d.maxSize    { return err }   // ② 再校验
payloadLen := frameLen - CmdFieldSize
payload := make([]byte, payloadLen)         // ③ 最后才分配
```

如果反过来——先 `make` 再校验——`panic` 会发生在校验之前。

而这个 `panic` 在 Gateway 的调用链里**没有 recover**：

```go
frames, decErr := c.decoder.Feed(buf[:n])
if decErr != nil {
	c.Close()
	return
}
```

`panic` 会一路向上冒泡，**带走整个 Gateway 进程**。一个恶意客户端发 2 字节 `00 00`，就能让 20 万条连接同时断开。

所以这不是「报错」，这是**用一个可控的 error 换掉一个不可控的 panic**。差别是：前者只断一条连接，后者断整个节点。

---

## 六、缓冲容量管理：1024 与 16KB 的两个不同判断
这是全文件最容易被误读的 5 行代码：

```go
if rem == 0 {
	d.buf = d.buf[:0]
	// 防止偶发大包导致单连接解码缓冲永久占住大块底层数组内存
	if cap(d.buf) > 16*1024 {
		d.buf = make([]byte, 0, 1024)
	}
}
```

### 6.1 先澄清：`cap` 判断的是「历史峰值」，不是「当前帧大小」
`append` **只增不减**：一旦 `d.buf` 为了容纳一个 50KB 的大帧涨到 50KB，即使帧已经切走、`len` 归零，**`cap` 仍然是 50KB**。Go 不会自动把底层数组还回去。

所以那三行的语义是：

> 在「缓冲刚刚清空」这个唯一安全的时刻，检查这个容量是否还值得为这条连接留着。

### 6.2 为什么初始是 1024
回到 1.4 节的实测表：**所有「单条消息」类帧都在 1KB 以内**（19B ~ 775B）。

- 1024 意味着一条连接建立后，99% 的情况下第一次 `append` 就能装下，**一次分配、零扩容、零拷贝**。
- 为什么不是 4096：20 万连接下，1KB = **200 MB**，4KB = **800 MB**。省下的 600 MB 可以用来干别的。
- 为什么不是 256：图片消息 775B、鉴权 268B 都会超，一超就要扩容。Go 1.18+ 在 `cap ≥ 256` 后按 **1.25x** 增长，从 256 爬到 1024 要扩 6 次，每次都要拷贝。
- 顺带一提：1024 恰好是 Go `sizeclass` 的一个档位，分配时不会向上取整浪费。

### 6.3 为什么阈值是 16KB，而不是 64KB
`MaxFrameSize = 64KB` 是**协议允许的上限**，不是**常态**。真正决定阈值的，是「一旦留着会浪费多少内存」。

假设阈值设成 64KB：一个用户点了一次「补拉 100 条历史」，收到 27.9KB 批量推送，`d.buf` 涨到 32KB 或 64KB。切完后 `cap ≤ 64KB`，**不回收**。这条连接从此永久占着 64KB，而它接下来可能只是每 30 秒发一个 28 字节的心跳。

最坏情况：

```
20 万连接 × 10% 遇到过一次大批量 × 64KB = 1.28 GB 纯浪费
```

16KB 的分界点正好卡在两种场景之间：

| 场景 | 实测体积 | 判定 | 理由 |
|---|---|---|---|
| 批量 20 条 | 5.6 KB | **保留** | 常态，下次还会用，避免从 1KB 重新爬 |
| 批量 100 条 | 27.9 KB | **释放** | 偶发（只在补拉历史时出现） |

而且它留了 **4 倍安全边际**（64 / 16）：即使某个连接真的频繁发 60KB 大包，最多也只是多一次重新分配，不会失控。

### 6.4 为什么只在 `rem == 0` 时回收
```go
if rem == 0 {
	// 缓冲彻底空了 → 可以安全重分配
} else {
	copy(d.buf, d.buf[offset:])   // 有半包残留 → 底层数组必须保留
	d.buf = d.buf[:rem]
}
```

`rem > 0` 意味着还有半包数据没消费完。这时候重新 `make` 会把残留的半个帧**直接丢掉**。

而且 `rem > 0` 时 `cap` 大是**合理的**——正说明这个连接正在收一个大帧，不该回收。

只有在「所有帧都切完、缓冲彻底空了」的瞬间，回收才是既安全又有意义的。

### 6.5 这个设计的代价：分配抖动
有一条真实缺陷：**如果一条连接频繁收到大包，会出现反复分配/释放**。

以超活跃大群用户为例，每次同步都收到 27.9KB 批量：

1. `append` 把 `buf` 从 1KB 爬到 32KB（约 19 次扩容，累计拷贝约 500KB）
2. 切完，`rem == 0`，`cap = 32KB > 16KB`，**缩回 1KB**
3. 下次同步，又从 1KB 爬一遍

在 GC 上表现为「反复分配/释放 32KB 对象」，推高分配速率，间接增加 GC 频率。

更优的做法有两种，但都有代价：

| 方案 | 代价 |
|---|---|
| 按连接历史自适应（记录最近 N 次最大帧，用 P95 作保留容量） | 需要额外状态，且要处理「行为突变」 |
| `sync.Pool` 管理大缓冲池 | 要处理归还时机，且池化对象可能被 GC 回收 |

当前实现选择「简单优先」，理由是：**IM 场景下绝大多数连接、绝大多数时候都在传小消息**，抖动只发生在少数重度用户身上，代价可接受。

---

## 七、出错的代价：一条畸形帧 = 一条连接
`Feed` 返回 error 之后，调用方**没有任何容错**：

```go
// reactor_linux.go:182
frames, decErr := c.decoder.Feed(buf[:n])
if decErr != nil {
	c.Close()      // ← 整条连接关掉
	return         // ← frames 被丢弃
}
```

所以实际后果是两条：

1. **连接立即关闭**，客户端表现为「莫名掉线」，然后走重连流程（重新鉴权、重新绑会话）。
2. **已经解析出来的正常帧也一起丢弃**。

第 2 点容易被忽略：`Feed` 的语义是「部分成功 + 报错」——它返回 `(frames, err)`，`frames` 里可能有已切好的正常帧。实测「1 个正常帧 + 1 个畸形帧」的输入：

```
err = 非法帧长度（小于命令字长度）: 0 < 2, 返回帧数 = 1
```

但调用方看到 `err != nil` 就直接 `return`，那 1 个正常帧永远不会被处理。

**为什么这样是对的**：`frameLen < CmdFieldSize` 意味着**长度字段本身不可信**。一旦长度错了，后面所有帧的边界都无从推断——你可能把 payload 中间的某 2 字节当成下一帧的长度，继续解析只会读出垃圾。

在「丢掉几个可能正常的帧」和「把垃圾数据当业务消息处理」之间，前者是正确选择。后者在 IM 里可能意味着**把 A 的消息投给 B 的会话**。

---

## 八、Payload 为什么必须拷贝
```go
payload := make([]byte, payloadLen)
copy(payload, d.buf[offset+HeaderSize:offset+total])
frames = append(frames, Frame{Cmd: cmd, Payload: payload})
```

看起来是多余的一次拷贝——直接 `Payload: d.buf[offset+HeaderSize : offset+total]` 不是更快？

**不行，因为 `d.buf` 会被复用。** 下一次 `Feed` 会往同一个底层数组 `append` 新数据，直接覆盖掉旧内容。而 `Frame` 的生命周期远长于一次 `Feed`：

```
Feed 返回 Frame
  → dispatchFrame
    → enqueueProcFrame（进入 procQueue 排队）
      → procLoop 异步消费
        → handleBizFrame → json.Unmarshal(f.Payload)
```

如果 `Payload` 只是底层数组的切片，等 `procLoop` 真正处理时，数据可能已经被下一次读覆盖了——**表现为「消息内容错乱」或「JSON 解析失败」，而且极难复现**。

这是典型的「切片别名」陷阱。代价是每帧一次内存分配 + 拷贝，但没办法绕开，除非引入引用计数（复杂度会高得多）。

---

## 九、命令字一览
22 个命令字按功能分四组，全部是 `uint16`：

| 分组 | 命令字 | 说明 |
|---|---|---|
| **心跳** | `CmdPing=1` / `CmdPong=2` | Gateway 本地应答，不打到 State/Worker |
| **鉴权** | `CmdVerifyReq=10` / `CmdVerifyAck=11` | 首包登录，绑定设备与会话 |
| | `CmdReconnectReq=12` / `CmdReconnectAck=13` | 断线宽限租约内快速重连 |
| **消息** | `CmdUplinkMsg=20` / `CmdUplinkAck=21` | 上行消息与受理确认 |
| | `CmdDownlinkPush=30` / `CmdDownlinkBatch=31` / `CmdDownlinkAck=32` | 下行单条/合批推送与客户端确认 |
| | `CmdSyncReq=40` / `CmdSyncAck=41` | 分页增量补拉 |
| | `CmdSyncConvsReq=42` / `CmdSyncConvsAck=43` | 会话水位批量对账 |
| | `CmdReadReport=50` / `CmdReadAck=51` | 已读位点上报 |
| | `CmdRecallReq=60` / `CmdRecallAck=61` | 消息撤回 |
| **房间与管控** | `CmdJoinRoom=70` / `CmdJoinRoomAck=71` | 进直播间（本机验签 O(1) 登记） |
| | `CmdLeaveRoom=72` / `CmdLeaveRoomAck=73` | 退直播间 |
| | `CmdKickNotice=90` | 踢下线通知（单向，无 ack） |

**设计规律**：大多数请求和响应命令成对定义，例如 `SyncReq=40` 与 `SyncAck=41`；实际配对规则以各命令定义为准。`CmdKickNotice=90` 单独放在最后，因为它是**服务端单向推送**，没有请求方。

---

## 十、`request_id`：单连接内的请求/回包配对
`pkg/protocol/request_id.go` 只有 42 行，但解决一个关键问题：**同一条连接上并发多个请求，回包怎么对应？**

### 10.1 提取：解析失败返回 0
```go
// RequestID 从 JSON 载荷中读取可选的关联字段 request_id，用于把异步响应对应到发起的请求。
// 由服务端在处理上行请求时调用；解析失败返回 0，表示对方使用不携带关联字段的旧协议。
func RequestID(payload []byte) uint64 {
	var header struct {
		ID uint64 `json:"request_id"`
	}
	if json.Unmarshal(payload, &header) != nil {
		return 0
	}
	return header.ID
}
```

用匿名 struct 只反序列化一个字段，**不解析整个 payload**——`json.Unmarshal` 遇到不认识的字段会跳过，所以这个函数对任何 JSON 对象都安全，且开销与 payload 大小线性相关但常数极小。

返回 0 是一个刻意的「向后兼容」设计：老客户端不发 `request_id`，服务端就退化为「不带关联字段」的旧协议形态，而不是报错。

### 10.2 回填：字符串拼接而不是二次序列化
```go
// MarshalReply 序列化回复，保留未携带 request_id 时的旧版 JSON 形态。
func MarshalReply(v any, id uint64) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil || id == 0 {
		return data, err
	}
	if len(data) < 2 || data[0] != '{' || data[len(data)-1] != '}' {
		return nil, fmt.Errorf("protocol: correlated payload must be a JSON object")
	}
	empty := len(data) == 2
	data = data[:len(data)-1]              // 去掉结尾的 '}'
	if !empty {
		data = append(data, ',')           // 非空对象先补逗号
	}
	data = append(data, `"request_id":`...)
	data = strconv.AppendUint(data, id, 10)
	return append(data, '}'), nil
}
```

**为什么不 `map[string]any` 再序列化一次？** 那要做两遍完整解析：先 `Marshal(v)` 得到字节，再 `Unmarshal` 回 map，塞字段，再 `Marshal`。对于每秒数万次的回包，这个开销很可观。

这里直接在字节层面操作：去掉末尾 `}` → 补逗号 → 追加字段 → 补回 `}`。代价是必须校验 `v` 一定是 JSON 对象（数组和标量无法追加字段）。

### 10.3 三个要点
1. **作用域是「单连接」**，不是全局。不同连接可以用相同的 `request_id`，互不干扰。
2. **不参与持久化**。它只是传输层的配对标记，落库时会被丢弃。
3. **与 `client_msg_id` 完全不同**：`client_msg_id` 是业务幂等键（重试必须保持不变），`request_id` 是传输配对键（重试必须换新的）。

### 10.4 调用方：`correlatedReply` 一次绑定，处处生效
```go
// gateway.go：所有回包都通过 correlatedReply 自动带上原请求的 request_id
func (g *Gateway) correlatedReply(c *Conn, payload []byte) func(uint16, any, any) {
	id := protocol.RequestID(payload)
	return func(cmd uint16, v, fallback any) {
		g.replyJSON(c, cmd, v, fallback, id)
	}
}
```

每个 `handleXxxFrame` 开头调一次：

```go
func (g *Gateway) handleVerifyFrame(c *Conn, payload []byte) {
	reply := g.correlatedReply(c, payload)   // ← 只在这里提取一次
	// ...
	reply(protocol.CmdVerifyAck, ack, nil)   // ← 之后所有回包自动带 request_id
}
```

这样即使一个 handler 有多条返回路径（正常、400 参数错、503 下游不可用），**都不会漏带 `request_id`**。如果改成每个 `reply` 手动传 `id`，很容易在新增分支时忘记。

---

### 10.5 超时重试为什么使用新编号？

`Sync(g:1, req=7)` 超时后，SDK 删除请求 7 的等待项并返回。调用方重试时分配新编号，例如 `Sync(g:1, req=9)`；迟到的请求 7 回包不能配对到请求 9。中间的 `Sync(g:2, req=8)` 可以先完成，`g:1` 的补拉顺序仍由自己的 `seq` 和已确认游标决定。详见 [消息流水线与补拉](06-msgcore-transfer-消息流水线与分桶存储设计.md)。

---

## 十一、动手验证
```bash
# 单元测试（不需要外部依赖）
go test -v -run TestStream ./pkg/protocol/

# 交叉编译验证
GOOS=linux GOARCH=amd64 go build ./pkg/protocol/
```

建议自己动手加三个用例，覆盖本章的关键结论：

| 用例 | 期望 | 验证什么 |
|---|---|---|
| 一帧拆成两次 `Feed` | 第一次返回 0 帧，第二次返回 1 帧 | 半包保留 |
| 一次 `Feed` 喂 3 帧 | 返回 3 个 `Frame` | 粘包切分 |
| `frameLen = 0` | 返回 `ErrInvalidFrameLen`，**不 panic** | 边界①防负数 |

再加一个「反例」用例，验证 4.3 节的结论：

```go
// 喂一个 60KB 的大帧，切完后检查 cap 是否缩回 1024
d := NewStreamDecoder(MaxFrameSize)
big, _ := Encode(CmdDownlinkPush, make([]byte, 60*1024-8))
d.Feed(big.Bytes())
if cap(d.buf) != 1024 {
    t.Fatalf("期望容量缩回 1024，实际 %d", cap(d.buf))
}
```

把 `16*1024` 改成 `64*1024` 再跑一遍，这个断言就会失败——**这就是这个阈值存在的实证意义**。

---

## 十二、本章要点回顾

### 12.1 设计层：为什么要有协议
| 问题 | 答案 |
|---|---|
| 为什么要自定义协议 | TCP 只保证**字节**有序可靠，不保证**业务消息**可达、有序、不重不漏；IM 的 seq / ACK / 幂等 / 多端同步 / 已读位点必须由应用层协议承载 |
| IM 协议要分几层看 | 三层独立决策：**传输层**（TCP/QUIC）、**安全层**（TLS/国密/应用层加密）、**应用层**（帧格式 + 序列化 + 消息语义），任一层换掉不影响其余两层 |
| 评估协议看哪几条 | Plato 九条：性能、兼容、存储、计算、网络、安全、迭代、通用、可读。本项目优先性能 + 迭代 + 可读，牺牲通用性（只服务 IM） |
| 为什么不用 MQTT | 为物联网窄带设计，QoS 语义与 IM 的多端同步/漫游/已读位点不匹配，且 Topic 模型不适合「用户 ↔ 用户」的定向投递 |
| 为什么不用 WebSocket + JSON | WS 自带一层握手与掩码开销，服务端 20 万长连接下掩码与分片处理是纯损耗；且 WS 的「消息边界」是帧，仍需自己定义应用层帧 |
| 为什么不用 gRPC / Protobuf 直连 | gRPC 是「请求-响应」范式，不适合服务端主动推送；Protobuf 需要 schema 与代码生成，热更新命令字成本高，本项目选 JSON 换取迭代速度 |
| payload 为什么是 JSON 不是 Protobuf | ① 一套 struct 贯穿公网/gRPC/日志；② 零 protoc 工具链；③ **payload 在服务端是不透明字节**，只限长/字符串替换/截断，不解析；④ `content_type` 多态，Protobuf 的 `oneof` 会逼所有客户端同步升级 |
| JSON 到底比 Protobuf 大多少 | 实测同结构 `UplinkMsg`：纯文本 124B vs 50B（2.48x）、群聊@ 235B vs 119B（1.97x）、图片 URL 262B vs 156B（1.68x）。差额主因是**字段名重复**，base64 只占 10–37% |
| JSON 编解码 CPU 贵多少 | `Unmarshal` 实测 960ns / 368B / 8 allocs，`Marshal` 190ns / 2 allocs；Protobuf 生成代码约 100–200ns，慢 5–8 倍 |
| 什么时候该换 Protobuf | CPU 永远不是理由（10 万帧/秒才省 0.08 核）；驱动力是带宽，百万帧/秒才痛。换的顺序：先换内部 gRPC，公网帧头不动，或先上 zstd 压缩 |
| 为什么 TCP 不是 UDP / QUIC | IM 要的是可靠有序（消息不能乱），UDP 要自己实现重传/拥塞控制等于重造 TCP；QUIC 在弱网下有优势，但 Go 生态与运维成熟度当时不足，留作演进项 |
| 为什么 TLS 不在 Gateway 做 | TLS 终止放在 L7 负载均衡（Nginx/云 LB），Gateway 拿到的就是明文 TCP。好处：证书轮换与 Gateway 发布解耦，Gateway 少一次对称加解密开销 |
| 自研协议的代价 | 没有生态（抓包工具、调试器要自己写）、没有跨语言实现、协议一旦上线就难改（要靠版本号或新命令字兼容）——必须诚实承认 |

### 12.2 传输层：粘包与切帧
| 问题 | 答案 |
|---|---|
| TCP 为什么会粘包/拆包 | TCP 是**字节流**，不保留应用层 `Write` 边界；内核按 MSS 分段、按到达时机交付，`Read` 一次可能拿到半包、两包、或一包半 |
| 拆包四种形态 | ① 一包一次读完（理想）；② 半包（拆）；③ 多包粘一起（粘）；④ 半包 + 整包混合（最常见） |
| 三种解决思路 | ① 固定长度（简单但浪费，只适合定长命令）；② 分隔符（如 `\r\n`，二进制不安全，需转义）；③ **长度前缀法**（变长 + 二进制安全 + 流式切帧，本项目选它） |
| 长度前缀法解决什么 | 一次 `Read` 后先读长度字段，就能判断「够不够一帧」，不够就等下次；够就切出来继续循环 |
| 大端还是小端 | 本项目 `binary.LittleEndian`（x86/ARM 原生序，省一次字节翻转）；跨语言对接时必须在协议文档里写死，否则 258 会读成 513 |
| 本项目与 Plato 14B 固定头对比 | Plato：`1B Version + 1B MsgType + 4B MsgLen + 4B VarHeadLen + 4B CRC32 = 14B` 定长头，再跟「可变头 + Protobuf body」，可版本协商、可 CRC 自检、可无 schema 读头；本项目：`4B 头（2B len + 2B cmd）+ JSON body`，无版本号、无 CRC、无 magic。前者适合长生命周期、跨团队协议；后者适合单团队快速迭代 |
| TCP 可靠是否等于业务可靠 | **不等于**。TCP 只保证「连接不断时字节不丢不乱」，但进程崩溃、写成功未落库、多线程并发写导致业务乱序，都会让消息实际丢失或错序 |
| 业务可靠靠什么补 | 三层：① 传输层 `request_id` 配对（本章第十节）；② 业务层 `client_msg_id` 幂等 + 服务端 `seq` 递增；③ 会话层 `server_msg_id` + 拉取补偿（见 `06-msgcore` 一章） |

### 12.3 实现层：`StreamDecoder` 逐行
| 问题 | 答案 |
|---|---|
| 帧长什么样 | `[2B Len][2B Cmd][Payload]`，Len 含 Cmd 不含自己；最小合法帧 4B（Len=2，空 payload） |
| 为什么 2 字节长度 | 最小心跳帧 `02 00 02 00` 只有 4B，SDK 实际心跳 28B（带 `request_id`）。2B 长度字段每帧省 2B，高频心跳下每天约省 1.1GB 出口；代价是单帧上限 64KiB-1 |
| 循环是 2 字节步进吗 | **不是**，步长是 `total = 2 + frameLen`，最小 4 字节。`offset` 永远指向「下一帧的起始位置」 |
| 为什么门槛是 `len-offset >= 2` | 少于 2 字节读不出长度字段；写成 `>= 1` 会 `d.buf[offset:offset+2]` 切片越界 panic |
| `frameLen = 0` 会怎样 | 返回 `ErrInvalidFrameLen`，**不 panic**（校验在 `make` 之前）。真正的危险是 `payloadLen = frameLen - 2` 变负 → `make([]byte, -2)` panic，所以必须先判 `frameLen < 2` |
| 为什么要判 `frameLen > maxSize` | 2B 长度理论上限 65535，但 `maxSize` 可由调用方收紧（本项目 `MaxFrameSize = 64KiB-1`）。伪造长度会导致无界分配 → OOM |
| 初始缓冲为什么 1024 | 覆盖 99% 单条消息帧，20 万连接只占 200MB；开太大是纯浪费（每连接独立缓冲） |
| 回收阈值为什么 16KB | 判的是「历史峰值容量」不是「当前帧大小」。阈值设 64KB 会让「偶发一次大包」变成永久占用：10% 连接中招就是 20 万 × 10% × 64KB = 1.28GB 纯浪费，全部中招则是 12.8GB |
| 为什么只在 `rem == 0` 回收 | 有半包残留时重分配（`make` 新数组）会把残留字节丢掉，下次 `Feed` 就从帧中间开始解，整条流错位 |
| Payload 为什么必须拷贝 | `d.buf` 是复用的滑动窗口，下次 `Feed` 会 `copy` 覆盖；不拷贝就是切片别名，业务层异步处理时读到的是后来的字节 |
| 一条畸形帧的代价 | `handleEpollRead` 收到 error 直接 `c.Close()`：**整条连接关闭，且同一批已解析出的正常帧一并丢弃**。这是「宁可错杀，不可错放」的取舍 |
| 为什么不做「跳过畸形帧继续解」 | 长度字段一旦不可信，后续所有字节的边界都不可信，继续解只会产生更多垃圾帧，还可能被利用做协议混淆攻击 |
