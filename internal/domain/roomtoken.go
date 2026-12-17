// Package domain 的进房票据部分实现直播间 RoomToken 的签发与本地验签：业务方鉴权后
// 签发绑定（租户、用户、房间、过期时间）的短期票据，Gateway 沿 TCP 长连接收到后
// 纯 CPU 无状态校验即可 O(1) 写入本机房间表，无需业务方跨网 RPC 查询路由。
package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// DefaultRoomTokenSecret 是本地开发与单测默认的直播间进房票据密钥（生产部署请通过 --room-secret 注入独立密钥）。
const DefaultRoomTokenSecret = "shipim-room-token-dev-secret"

var (
	ErrInvalidRoomToken = errors.New("invalid room_token")                        // 进房票据格式错误、参数缺失或 HMAC 签名校验失败
	ErrRoomTokenExpired = errors.New("room_token expired")                        // 进房票据已超过有效期
	ErrRoomTokenScope   = errors.New("room_token tenant, uid or room_id mismatch") // 进房票据绑定的租户、用户或房间标识与当前请求不匹配
)

// roomTokenClaims 表示进房票据 JSON 载荷中的精简声明字段。
type roomTokenClaims struct {
	AppID  string `json:"a,omitempty"` // 绑定的规范化租户标识（非多租户旧票据可为空）
	UID    uint64 `json:"u"`           // 授权进房的用户 ID
	RoomID string `json:"r"`           // 授权进入的目标房间 ID
	Exp    int64  `json:"e"`           // 票据过期时间戳（Unix 秒）
}

// SignRoomToken 由业务方（如直播拉流接口）在鉴权通过后签发短期 HMAC-SHA256 进房票据。
// 客户端拿到后沿已有 TCP 长连接直发给所在 Gateway，Gateway 纯 CPU 本地验签后 O(1) 写入本机房间表，无需业务方跨网 RPC 查路由。
func SignRoomToken(secret string, uid uint64, roomID string, expireAt time.Time) (string, error) {
	return signRoomToken(secret, "", uid, roomID, expireAt)
}

// SignTenantRoomToken 签发绑定租户、用户与房间三元组的短期进房票据。
func SignTenantRoomToken(secret, appID string, uid uint64, roomID string, expireAt time.Time) (string, error) {
	return signRoomToken(secret, NormalizeAppID(appID), uid, roomID, expireAt)
}

// signRoomToken 序列化进房声明并计算 Base64URL + HMAC-SHA256 签名，生成 "<payload>.<sig>" 票据。
func signRoomToken(secret, appID string, uid uint64, roomID string, expireAt time.Time) (string, error) {
	if secret == "" || uid == 0 || roomID == "" {
		return "", ErrInvalidRoomToken
	}
	payload, err := json.Marshal(roomTokenClaims{
		AppID:  appID,
		UID:    uid,
		RoomID: roomID,
		Exp:    expireAt.Unix(),
	})
	if err != nil {
		return "", err
	}
	// 对 JSON 载荷进行 Base64URL 编码，再计算 HMAC-SHA256 摘要作为签名段
	encPayload := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(encPayload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return encPayload + "." + sig, nil
}

// VerifyRoomToken 在 Gateway 本地执行微秒级无状态验签，核对签名、有效期以及 (uid, roomID) 绑定关系，杜绝越权偷听或篡改。
func VerifyRoomToken(secret, token string, expectedUID uint64, expectedRoomID string, now time.Time) error {
	return verifyRoomToken(secret, token, "", expectedUID, expectedRoomID, now)
}

// VerifyTenantRoomToken 校验绑定租户的进房票据，严格核对签名、有效期及 (appID, uid, roomID) 作用域。
func VerifyTenantRoomToken(secret, token, appID string, expectedUID uint64, expectedRoomID string, now time.Time) error {
	return verifyRoomToken(secret, token, NormalizeAppID(appID), expectedUID, expectedRoomID, now)
}

// verifyRoomToken 执行进房票据的完整验签、解码、过期检查与作用域比对。
func verifyRoomToken(secret, token, appID string, expectedUID uint64, expectedRoomID string, now time.Time) error {
	// 1. 校验必要入参及 "<encPayload>.<encSig>" 两段结构
	if secret == "" || token == "" || expectedUID == 0 || expectedRoomID == "" {
		return ErrInvalidRoomToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return ErrInvalidRoomToken
	}
	encPayload, encSig := parts[0], parts[1]

	// 2. 解码签名并使用常量时间比对验证 HMAC-SHA256 完整性
	gotSig, err := base64.RawURLEncoding.DecodeString(encSig)
	if err != nil {
		return ErrInvalidRoomToken
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(encPayload))
	wantSig := mac.Sum(nil)
	if !hmac.Equal(gotSig, wantSig) {
		return ErrInvalidRoomToken
	}

	// 3. 解码并反序列化 JSON 声明载荷
	rawPayload, err := base64.RawURLEncoding.DecodeString(encPayload)
	if err != nil {
		return ErrInvalidRoomToken
	}
	var claims roomTokenClaims
	if err := json.Unmarshal(rawPayload, &claims); err != nil {
		return ErrInvalidRoomToken
	}
	// 4. 校验票据有效期与 (AppID, UID, RoomID) 绑定关系
	if now.Unix() >= claims.Exp {
		return ErrRoomTokenExpired
	}
	if claims.AppID != appID || claims.UID != expectedUID || claims.RoomID != expectedRoomID {
		return ErrRoomTokenScope
	}
	return nil
}
