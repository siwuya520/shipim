// rpcx 包的 transport.go 统一封装进程间 gRPC 的双向 TLS 传输与鉴权：
// 负责从环境变量加载 mTLS 证书、校验 SPIFFE 角色身份、按角色白名单拦截方法调用，
// 并为各进程提供建连与服务端构建入口；开发环境允许零值回退为明文传输。
package rpcx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Transport 封装单个 ShipIM 进程的双向 TLS（mTLS）证书与信任根配置；零值表示本地测试用的明文传输。
type Transport struct {
	cert  *tls.Certificate // 当前进程的 X.509 客户端/服务端共用证书及私钥
	roots *x509.CertPool   // 用于校验对端身份的 CA 根证书池
}

// LoadTransport 从环境变量加载进程证书与信任根，并校验当前证书包含期望的 SPIFFE 角色身份。
// 生产环境（dev=false）要求三个环境变量全部配置；开发环境允许全空以回退明文模式。
func LoadTransport(dev bool, role string) (Transport, error) {
	caFile, certFile, keyFile := os.Getenv("SHIPIM_RPC_TLS_CA"), os.Getenv("SHIPIM_RPC_TLS_CERT"), os.Getenv("SHIPIM_RPC_TLS_KEY")
	// 开发模式且未配置任何 TLS 文件时，返回零值启用明文传输
	if dev && caFile == "" && certFile == "" && keyFile == "" {
		return Transport{}, nil
	}
	// 生产模式或仅配置了部分 TLS 文件时直接报错，防止静默降级为明文
	if caFile == "" || certFile == "" || keyFile == "" {
		return Transport{}, fmt.Errorf("set SHIPIM_RPC_TLS_CA, SHIPIM_RPC_TLS_CERT and SHIPIM_RPC_TLS_KEY")
	}
	// 读取并解析 CA 根证书 PEM
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return Transport{}, fmt.Errorf("read RPC CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return Transport{}, fmt.Errorf("invalid RPC CA PEM")
	}
	// 加载本进程证书与私钥对
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return Transport{}, fmt.Errorf("load RPC certificate: %w", err)
	}
	// 校验本进程叶子证书的 SAN URI 是否包含对应的内部服务角色身份
	if !hasRole(cert.Leaf, role) {
		return Transport{}, fmt.Errorf("RPC certificate is missing shipim %s identity", role)
	}
	return Transport{cert: &cert, roots: roots}, nil
}

// hasRole 检查 X.509 证书的 URI SAN 中是否包含指定的 SPIFFE 角色标识（spiffe://shipim/internal/<role>）。
func hasRole(cert *x509.Certificate, role string) bool {
	if cert == nil {
		return false
	}
	for _, uri := range cert.URIs {
		if uri.String() == "spiffe://shipim/internal/"+role {
			return true
		}
	}
	return false
}

// firstTransport 从可变参数中提取首个 Transport 配置，未传入时返回零值。
func firstTransport(transports []Transport) Transport {
	if len(transports) > 0 {
		return transports[0]
	}
	return Transport{}
}

// NewServer 基于当前 Transport 配置构建 gRPC 服务端；启用 mTLS 时强制校验客户端证书并挂载方法级鉴权拦截器。
func (t Transport) NewServer(opts ...grpc.ServerOption) *grpc.Server {
	if t.cert != nil {
		// 启用双向 TLS 1.2+ 认证，并通过 authorizeRPC 校验调用方角色是否有权访问目标方法
		opts = append(opts,
			grpc.Creds(credentials.NewTLS(&tls.Config{
				MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*t.cert},
				ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: t.roots,
			})),
			grpc.ChainUnaryInterceptor(authorizeRPC),
		)
	}
	return NewGRPCServer(opts...)
}

// dial 向目标地址发起 gRPC 拨号；启用 mTLS 时通过 VerifyConnection 校验对端证书具备期望的服务角色。
func (t Transport) dial(addr, role string) (*grpc.ClientConn, error) {
	if addr == "" {
		return nil, fmt.Errorf("rpcx: empty grpc target address")
	}
	creds := insecure.NewCredentials()
	if t.cert != nil {
		// 构造客户端 mTLS 凭证并在握手阶段严格验证对端叶子证书的 SPIFFE 角色
		creds = credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*t.cert}, RootCAs: t.roots,
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) == 0 || !hasRole(state.PeerCertificates[0], role) {
					return fmt.Errorf("RPC peer is not the expected %s service", role)
				}
				return nil
			},
		})
	}
	return grpc.NewClient(addr, grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})))
}

// authorizeRPC 是 gRPC 服务端一元拦截器，从 TLS 对端已验证证书链中提取调用方身份并按方法白名单鉴权。
func authorizeRPC(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing RPC peer")
	}
	// 确认连接携带了通过 CA 校验证书链的 TLS 认证信息
	auth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(auth.State.VerifiedChains) == 0 || len(auth.State.VerifiedChains[0]) == 0 {
		return nil, status.Error(codes.Unauthenticated, "unverified RPC peer")
	}
	// 匹配当前 RPC 方法允许的调用方角色列表
	for _, role := range allowedRoles(info.FullMethod) {
		if hasRole(auth.State.VerifiedChains[0][0], role) {
			return handler(ctx, req)
		}
	}
	return nil, status.Error(codes.PermissionDenied, "RPC caller role is not authorized")
}

// allowedRoles 返回指定 gRPC 全限定方法名允许调用的内部服务角色白名单。
func allowedRoles(method string) []string {
	switch method {
	case "/" + workerServiceName + "/HandleUplink", "/" + workerServiceName + "/HandleSync",
		"/" + workerServiceName + "/HandleSyncConvs", "/" + workerServiceName + "/HandleReadReport", "/" + workerServiceName + "/HandleRecall":
		return []string{"gateway", "state"}
	case "/" + workerServiceName + "/GuildChanges", "/" + workerServiceName + "/GuildCatalog", "/" + workerServiceName + "/GuildRoster", "/" + stateServiceName + "/UpdateGuildRoute", "/" + stateServiceName + "/OpenGuildGateway":
		return []string{"gateway"}
	case "/" + workerServiceName + "/SubmitGuild", "/" + workerServiceName + "/GuildEvent", "/" + workerServiceName + "/BizGroupPush":
		return []string{"game"}
	case "/" + stateServiceName + "/VerifySession", "/" + stateServiceName + "/ReconnectSession",
		"/" + stateServiceName + "/RenewSessions", "/" + stateServiceName + "/OnFrame", "/" + stateServiceName + "/OnDisconnect",
		"/" + stateServiceName + "/DisconnectSessions":
		return []string{"gateway"}
	case "/" + stateServiceName + "/KickUser", "/" + stateServiceName + "/BanUser":
		return []string{"operator"}
	case "/" + gatewayServiceName + "/BindUser", "/" + gatewayServiceName + "/KickConn", "/" + gatewayServiceName + "/KickConnWithNotice":
		return []string{"state"}
	case "/" + gatewayServiceName + "/PushDirect":
		return []string{"state", "worker"}
	case "/" + gatewayServiceName + "/PushGuild", "/" + gatewayServiceName + "/InstallBlock", "/" + gatewayServiceName + "/PushByBlock", "/" + gatewayServiceName + "/BroadcastLocalRoom":
		return []string{"worker"}
	}
	return nil
}
