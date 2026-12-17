// HMAC 访问令牌鉴权测试：验证签名校验对 user_id/app_id 错配、签名篡改与过期的拒绝。
// 通过注入 NowFn 固定时间，纯内存无外部依赖。
package domain_test

import (
	"context"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// TestHMACTokenAuth_SignValidateTamperAndExpire 验证合法令牌通过校验，身份错配、签名篡改与过期均被拒绝。
func TestHMACTokenAuth_SignValidateTamperAndExpire(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1730000000, 0)
	auth := &domain.HMACTokenAuth{
		Secret: "prod-hmac-secret-key-2026",
		NowFn:  func() time.Time { return now },
	}

	tok, err := domain.SignAccessToken(auth.Secret, "gourmet", 10086, now.Add(10*time.Minute))
	if err != nil {
		t.Fatalf("SignAccessToken failed: %v", err)
	}
	if err := auth.Validate(ctx, "gourmet", 10086, tok); err != nil {
		t.Fatalf("expected valid token, got: %v", err)
	}

	// Wrong user_id must be rejected
	if err := auth.Validate(ctx, "gourmet", 10087, tok); err == nil {
		t.Fatal("expected user_id mismatch rejection")
	}
	// Wrong app_id must be rejected
	if err := auth.Validate(ctx, "other_app", 10086, tok); err == nil {
		t.Fatal("expected app_id mismatch rejection")
	}
	// Tampered signature must be rejected
	if err := auth.Validate(ctx, "gourmet", 10086, tok+"x"); err == nil {
		t.Fatal("expected tampered token rejection")
	}
	// Expired token must be rejected
	now = now.Add(11 * time.Minute)
	if err := auth.Validate(ctx, "gourmet", 10086, tok); err == nil {
		t.Fatal("expected expired token rejection")
	}
}
