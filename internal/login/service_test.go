// 登录服务测试：验证无合作方验签器时签名登录被拒，以及完整 HTTP 登录→Agent 派发链路的空 token 401、
// 跨实例候选与兼容字段。用 httptest 与内存实现，无外部依赖。
package login

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/navigator"
)

// TestSignedLoginRequiresPartnerVerifier 验证未配置 PartnerVerifier 时签名登录返回 503 且不签发令牌。
func TestSignedLoginRequiresPartnerVerifier(t *testing.T) {
	svc := New(navigator.NewScheduler(), domain.NewHMACTokenAuth("test-access"), nil, nil)
	svc.EnableDemoLogin()
	req := LoginReq{AppID: "gourmet", Partner: "wx", Pid: "test", Ptoken: "unverified"}
	if ack := svc.HandleLogin(context.Background(), req); ack.Code != 503 || ack.AccessToken != "" {
		t.Fatalf("signed login without a partner verifier: %+v", ack)
	}
}

// TestLoginAndEmbeddedAgentDispatch 验证登录取票后空 token 被 401 拒绝，合法 token 返回跨实例候选与兼容字段。
func TestLoginAndEmbeddedAgentDispatch(t *testing.T) {
	sched := navigator.NewScheduler()
	now := time.Now()
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-1", AppID: "gourmet", Addr: "10.0.0.1:9000", Protocol: "tcp", Zone: "zone-a",
		ConnNum: 100, MaxConn: 10000, ReportedAt: now,
	})
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-2", AppID: "gourmet", Addr: "10.0.0.2:9000", Protocol: "tcp", Zone: "zone-b",
		ConnNum: 100, MaxConn: 10000, ReportedAt: now,
	})

	svc := New(sched, &memory.TokenAuth{}, []string{"worker-1", "worker-2"}, map[int32]string{101: "game-s101"})
	svc.EnableDemoLogin()
	srv := httptest.NewServer(svc.HTTPHandler())
	defer srv.Close()

	// 1. 账号登录获取 UserID 与 AccessToken
	loginBody, _ := json.Marshal(LoginReq{AppID: "gourmet", Partner: "wx_minigame", Pid: "openid_abc", Ptoken: "pt_1", ServerID: 101})
	resp, err := http.Post(srv.URL+"/v1/login", "application/json", bytes.NewReader(loginBody))
	if err != nil {
		t.Fatalf("login http error: %v", err)
	}
	var lAck LoginResp
	_ = json.NewDecoder(resp.Body).Decode(&lAck)
	_ = resp.Body.Close()
	if lAck.Code != 0 || lAck.UserID == 0 || lAck.AccessToken == "" {
		t.Fatalf("unexpected login resp: %+v", lAck)
	}

	// 2. 空 Token 访问 /v1/im/agent 必须被拒绝 401
	badBody, _ := json.Marshal(AgentReq{AppID: "gourmet", UserID: lAck.UserID, AccessToken: ""})
	badResp, _ := http.Post(srv.URL+"/v1/im/agent", "application/json", bytes.NewReader(badBody))
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for empty token, got %d", badResp.StatusCode)
	}
	_ = badResp.Body.Close()

	// 3. 合法 Token 调用 /v1/im/agent，校验 4 个现网兼容字段 + 跨实例 Candidates + TTL
	agentBody, _ := json.Marshal(AgentReq{
		AppID: "gourmet", UserID: lAck.UserID, AccessToken: lAck.AccessToken, CommType: "tcp", ServerID: 101,
	})
	aResp, err := http.Post(srv.URL+"/v1/im/agent", "application/json", bytes.NewReader(agentBody))
	if err != nil {
		t.Fatalf("agent http error: %v", err)
	}
	var aAck AgentResp
	_ = json.NewDecoder(aResp.Body).Decode(&aAck)
	_ = aResp.Body.Close()
	if aAck.Code != 0 || aAck.Server == "" || aAck.WorkerSvcID == "" || aAck.GameSvcID != "game-s101" {
		t.Fatalf("unexpected agent resp: %+v", aAck)
	}
	if len(aAck.Candidates) != 2 || aAck.Candidates[0].SvcID == aAck.Candidates[1].SvcID || aAck.TTLSeconds == 0 {
		t.Fatalf("expected 2 distinct cross-instance candidates with ttl, got %+v", aAck)
	}
	if aAck.BackupServer != aAck.Candidates[1].Addr {
		t.Fatalf("expected BackupServer upgraded to cross-instance addr %s, got %s", aAck.Candidates[1].Addr, aAck.BackupServer)
	}
}
