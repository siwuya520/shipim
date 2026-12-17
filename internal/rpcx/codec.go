// rpcx 包的 codec.go 定义跨进程 gRPC 的自定义 JSON 编解码器与通用服务端装配工具：
// 它让内部 RPC 在不引入 protoc 生成代码的前提下，与 api/proto/shipim.proto 契约保持 1:1 对齐，
// 并给所有进程入口提供统一的 grpc.Server 构造与一元方法适配器。
package rpcx

import (
	"context"
	"encoding/json"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

const (
	codecName         = "shipim-json"   // 自定义 gRPC JSON 编解码器注册名
	defaultRPCTimeout = 3 * time.Second // 跨进程内部 gRPC 单次调用默认超时时间
)

// jsonCodec 为真实 HTTP/2 gRPC 传输层提供零 protoc 依赖的编解码器（与 api/proto/shipim.proto 契约 1:1 对齐）。
type jsonCodec struct{}

// Marshal 将请求或响应对象序列化为 JSON 字节流。
func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
// Unmarshal 将接收到的 JSON 字节流反序列化到目标对象。
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
// Name 返回编解码器在 gRPC 框架中的唯一名称。
func (jsonCodec) Name() string                       { return codecName }

// init 在包加载时向 gRPC 全局编码注册表注册 jsonCodec。
func init() {
	encoding.RegisterCodec(jsonCodec{})
}

// NewGRPCServer 创建使用 ShipIM gRPC 编解码器的真实 HTTP/2 gRPC 服务端。
func NewGRPCServer(opts ...grpc.ServerOption) *grpc.Server {
	// 强制服务端使用自定义 jsonCodec，并追加调用方传入的额外选项（如 mTLS、拦截器）
	allOpts := append([]grpc.ServerOption{
		grpc.ForceServerCodec(jsonCodec{}),
	}, opts...)
	return grpc.NewServer(allOpts...)
}

// ServerHandle 封装独立进程 gRPC 服务句柄以便优雅停机。
type ServerHandle struct {
	Addr string // 实际监听的 RPC 地址（含端口）
	Stop func() // 优雅关闭 gRPC 服务的回调函数
}

// unaryMethod 将泛型强类型一元 RPC 处理函数适配为标准 grpc.MethodDesc，免去手写类型断言样板代码。
func unaryMethod[Service, Req, Resp any](service, method string, call func(Service, context.Context, *Req) (*Resp, error)) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: method,
		Handler: func(srv any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			// 分配并解码请求结构体
			req := new(Req)
			if err := decode(req); err != nil {
				return nil, err
			}
			// 无拦截器时直接执行业务方法
			if interceptor == nil {
				return call(srv.(Service), ctx, req)
			}
			// 有拦截器时构造完整方法元信息并经由拦截器链（如 mTLS SPIFFE 鉴权）放行后调用
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/" + service + "/" + method}
			return interceptor(ctx, req, info, func(ctx context.Context, body any) (any, error) {
				return call(srv.(Service), ctx, body.(*Req))
			})
		},
	}
}
