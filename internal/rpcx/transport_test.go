// RPC 传输层 mTLS 测试：用自签 CA 为不同角色签发证书，验证仅合法角色可调用 Worker RPC，错误角色与明文被拒。
// 纯本地 TCP 监听，无外部依赖。
package rpcx

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/msgcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestMutualTLSAuthenticatesAndAuthorizesWorkerRPC 验证 mTLS 双向认证与基于角色的授权，且调用方伪造的 Internal 标志不被信任。
func TestMutualTLSAuthenticatesAndAuthorizesWorkerRPC(t *testing.T) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)

	makeTransport := func(role string, serial int64) Transport {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse("spiffe://shipim/internal/" + role)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(serial), URIs: []*url.URL{uri}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return Transport{cert: &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots: roots}
	}

	srv := makeTransport("worker", 2).NewServer()
	RegisterWorkerServer(srv, msgcore.New(1, nil, nil, nil, nil), nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(ln) }()

	gateway := makeTransport("gateway", 3)
	// 覆盖合法 gateway 调用、错误调用方角色、错误目标角色与明文连接四类。
	cases := []struct {
		name       string
		transport  Transport
		serverRole string
		want       codes.Code
	}{
		{"gateway", gateway, "worker", codes.OK},
		{"wrong caller role", makeTransport("game", 4), "worker", codes.PermissionDenied},
		{"wrong server role", gateway, "state", codes.Unavailable},
		{"plaintext", Transport{}, "worker", codes.Unavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cc, err := tc.transport.dial(ln.Addr().String(), tc.serverRole)
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var ack domain.UplinkAck
			err = cc.Invoke(ctx, "/"+workerServiceName+"/HandleUplink", &UplinkRPCReq{Session: domain.Session{Internal: true}}, &ack)
			if status.Code(err) != tc.want {
				t.Fatalf("wanted %s, got %v", tc.want, err)
			}
			if tc.want == codes.OK && ack.Code != 401 {
				t.Fatalf("worker trusted Internal from the caller: %+v", ack)
			}
		})
	}
}
