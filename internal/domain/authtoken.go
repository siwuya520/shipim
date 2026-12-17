// Package domain 的鉴权部分实现无状态访问令牌与渠道登录票据的 HMAC-SHA256 签发与验签：
// 令牌载荷内嵌租户、用户与过期时间，验签后可提取受签名保护的权威 AppID，
// 防止客户端在请求包体中伪造租户标识。
package domain

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// TokenClaims 表示经签名核验通过后的权威令牌声明。
type TokenClaims struct {
	AppID    string // 签名保护的规范化租户标识
	UserID   uint64 // 令牌归属的用户唯一 ID
	ExpireMs int64  // 令牌过期时间戳（Unix 毫秒）
}

// ClaimsAuthenticator 允许鉴权器在验签通过后直接返回签名内的权威 AppID，防止客户端请求包体伪造租户。
type ClaimsAuthenticator interface {
	TokenAuthenticator
	// AuthenticateClaims 校验访问令牌并返回受签名保护的权威 TokenClaims。
	AuthenticateClaims(ctx context.Context, claimedAppID string, userID uint64, token string) (TokenClaims, error)
}

// AuthenticateAndResolveAppID 执行令牌校验并提取权威租户标识：
//   - 若鉴权器支持签名声明提取（如生产 HMACTokenAuth），强制以签名内的 AppID 为准；
//   - 否则在校验通过后返回规范化后的 claimedAppID。
func AuthenticateAndResolveAppID(ctx context.Context, auth TokenAuthenticator, claimedAppID string, userID uint64, token string) (string, error) {
	// 未配置鉴权器时（仅限本地/单测场景），直接返回规范化后的请求租户标识
	if auth == nil {
		return NormalizeAppID(claimedAppID), nil
	}
	// 优先走 ClaimsAuthenticator，提取签名内的权威 AppID 防止租户伪造
	if ca, ok := auth.(ClaimsAuthenticator); ok {
		claims, err := ca.AuthenticateClaims(ctx, claimedAppID, userID, token)
		if err != nil {
			return "", err
		}
		return NormalizeAppID(claims.AppID), nil
	}
	// 退化为通用 TokenAuthenticator 校验，通过后采用规范化的 claimedAppID
	if err := auth.Validate(ctx, claimedAppID, userID, token); err != nil {
		return "", err
	}
	return NormalizeAppID(claimedAppID), nil
}

// HMACTokenAuth 实现生产可用的无状态 HMAC-SHA256 访问令牌签发与验签器。
// 令牌格式：base64url("<app_id>|<user_id>|<expire_unix_ms>") + "." + base64url(HMAC-SHA256)
type HMACTokenAuth struct {
	Secret string           // 用于 HMAC-SHA256 签发与验签的共享密钥
	NowFn  func() time.Time // 可选时钟注入函数（为空时默认使用 time.Now，便于单测控时）
}

// NewHMACTokenAuth 创建基于共享密钥的 HMAC-SHA256 令牌鉴权器。
func NewHMACTokenAuth(secret string) *HMACTokenAuth {
	return &HMACTokenAuth{Secret: secret}
}

// SignAccessToken 为指定租户与用户签发带过期时间的访问令牌（空 appID 自动规范化为 default）。
func SignAccessToken(secret, appID string, userID uint64, expireAt time.Time) (string, error) {
	// 校验签发必需参数
	if secret == "" {
		return "", errors.New("token secret required")
	}
	if userID == 0 {
		return "", errors.New("user_id required")
	}
	// 规范化租户标识并按 "<app_id>|<user_id>|<expire_unix_ms>" 拼装载荷
	normApp := NormalizeAppID(appID)
	payload := fmt.Sprintf("%s|%d|%d", normApp, userID, expireAt.UnixMilli())
	encPayload := base64.RawURLEncoding.EncodeToString([]byte(payload))
	// 对编码后的载荷计算 HMAC-SHA256 签名并拼接为 "<payload>.<sig>"
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(encPayload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return encPayload + "." + sig, nil
}

// Validate 严格校验令牌签名完整性、有效期以及 (appID, userID) 身份一致性。
func (a *HMACTokenAuth) Validate(ctx context.Context, appID string, userID uint64, token string) error {
	_, err := a.AuthenticateClaims(ctx, appID, userID, token)
	return err
}

// AuthenticateClaims 验签并返回签名保护的权威 TokenClaims。
func (a *HMACTokenAuth) AuthenticateClaims(_ context.Context, claimedAppID string, userID uint64, token string) (TokenClaims, error) {
	// 1. 校验鉴权器配置与入参完整性
	if a == nil || a.Secret == "" {
		return TokenClaims{}, errors.New("token authenticator not configured")
	}
	if userID == 0 || token == "" {
		return TokenClaims{}, errors.New("empty token or user_id")
	}
	// 2. 拆分 "<encPayload>.<encSig>" 两段结构
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return TokenClaims{}, errors.New("malformed access token")
	}
	// 3. 重新计算 HMAC-SHA256 并使用常量时间比较防止时序侧信道攻击
	mac := hmac.New(sha256.New, []byte(a.Secret))
	_, _ = mac.Write([]byte(parts[0]))
	expectSig := mac.Sum(nil)
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(gotSig, expectSig) {
		return TokenClaims{}, errors.New("invalid token signature")
	}
	// 4. 解码并解析载荷中的三段声明：app_id | user_id | expire_unix_ms
	rawPayload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return TokenClaims{}, errors.New("invalid token payload")
	}
	fields := strings.Split(string(rawPayload), "|")
	if len(fields) != 3 {
		return TokenClaims{}, errors.New("invalid token claims")
	}
	tokAppID := NormalizeAppID(fields[0])
	tokUID, err1 := strconv.ParseUint(fields[1], 10, 64)
	expMs, err2 := strconv.ParseInt(fields[2], 10, 64)
	if err1 != nil || err2 != nil {
		return TokenClaims{}, errors.New("invalid token numeric claims")
	}
	// 5. 核对 user_id 以及显式声明的 app_id（若请求显式携带 claimedAppID 则必须与签名一致）
	if tokUID != userID {
		return TokenClaims{}, errors.New("token user_id mismatch")
	}
	if strings.TrimSpace(claimedAppID) != "" && NormalizeAppID(claimedAppID) != tokAppID {
		return TokenClaims{}, errors.New("token app_id mismatch")
	}
	// 6. 校验令牌是否已超过过期时间
	now := time.Now()
	if a.NowFn != nil {
		now = a.NowFn()
	}
	if now.UnixMilli() > expMs {
		return TokenClaims{}, errors.New("access token expired")
	}
	return TokenClaims{
		AppID:    tokAppID,
		UserID:   tokUID,
		ExpireMs: expMs,
	}, nil
}

// ============================================================
// 渠道登录票据验签器（PartnerVerifier 的 HMAC-SHA256 标准实现）
// ============================================================

// HMACPartnerVerifier 严格核验第三方/业务渠道票据的真实性、有效期及 (app_id, partner, pid) 归属。
// 票据格式：base64url("<app_id>|<partner>|<pid>|<expire_unix_ms>") + "." + base64url(HMAC-SHA256)
type HMACPartnerVerifier struct {
	Secret string           // 渠道票据 HMAC-SHA256 共享密钥
	NowFn  func() time.Time // 可选时钟注入函数（为空时默认使用 time.Now）
}

// NewHMACPartnerVerifier 创建基于共享密钥的渠道票据 HMAC-SHA256 验签器。
func NewHMACPartnerVerifier(secret string) *HMACPartnerVerifier {
	return &HMACPartnerVerifier{Secret: secret}
}

// SignPartnerTicket 为指定租户与渠道账号签发带过期时间的短时渠道登录票据。
// 由 Login 渠道登录接口在确认渠道账号归属后签发。
func SignPartnerTicket(secret, appID, partner, pid string, expireAt time.Time) (string, error) {
	if secret == "" {
		return "", errors.New("partner secret required")
	}
	if partner == "" || pid == "" {
		return "", errors.New("partner and pid required")
	}
	// 拼装 "<app_id>|<partner>|<pid>|<expire_unix_ms>" 并进行 Base64URL 编码与 HMAC 签名
	normApp := NormalizeAppID(appID)
	payload := fmt.Sprintf("%s|%s|%s|%d", normApp, partner, pid, expireAt.UnixMilli())
	enc := base64.RawURLEncoding.EncodeToString([]byte(payload))
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(enc))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return enc + "." + sig, nil
}

// VerifyPartnerTicket 核验渠道票据的签名、格式、主体归属 (app_id, partner, pid) 及有效期。
func (v *HMACPartnerVerifier) VerifyPartnerTicket(_ context.Context, appID, partner, pid, ptoken string) error {
	// 1. 校验验签器密钥与入参完整性
	if v == nil || v.Secret == "" {
		return errors.New("partner verifier secret not configured")
	}
	if partner == "" || pid == "" || ptoken == "" {
		return errors.New("missing partner, pid, or ptoken")
	}
	// 2. 拆分 "<encPayload>.<encSig>" 并执行常量时间 HMAC-SHA256 验签
	parts := strings.Split(ptoken, ".")
	if len(parts) != 2 {
		return errors.New("malformed partner ticket")
	}
	mac := hmac.New(sha256.New, []byte(v.Secret))
	_, _ = mac.Write([]byte(parts[0]))
	expectSig := mac.Sum(nil)
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(gotSig, expectSig) {
		return errors.New("invalid partner ticket signature")
	}
	// 3. 解码并解析四段声明：app_id | partner | pid | expire_unix_ms
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return errors.New("invalid partner ticket payload")
	}
	fields := strings.Split(string(raw), "|")
	if len(fields) != 4 {
		return errors.New("invalid partner ticket claims")
	}
	tApp := NormalizeAppID(fields[0])
	tPartner := fields[1]
	tPid := fields[2]
	expMs, pErr := strconv.ParseInt(fields[3], 10, 64)
	if pErr != nil {
		return errors.New("invalid partner ticket expiration")
	}
	// 4. 校验租户标识、渠道与渠道账号是否与登录请求完全一致
	if tApp != NormalizeAppID(appID) {
		return errors.New("partner ticket app_id mismatch")
	}
	if tPartner != partner || tPid != pid {
		return errors.New("partner ticket subject mismatch")
	}
	// 5. 校验渠道票据是否已过期
	now := time.Now()
	if v.NowFn != nil {
		now = v.NowFn()
	}
	if now.UnixMilli() > expMs {
		return errors.New("partner ticket expired")
	}
	return nil
}
