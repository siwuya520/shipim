// Package protocol 中与请求关联相关的辅助函数：从 JSON 请求里提取 request_id，
// 并在回复体上回填同一关联字段，供 Gateway 把异步响应对应到客户端的某次具体请求。
package protocol

import (
	"encoding/json"
	"fmt"
	"strconv"
)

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

// MarshalReply 序列化回复，保留未携带 request_id 时的旧版 JSON 形态。
// 带关联字段的协议约定载荷必须是 JSON 对象，这里直接把字段拼进对象尾部，避免二次解析；
// 由 Gateway 回包前调用，v 不是对象时返回错误。
func MarshalReply(v any, id uint64) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil || id == 0 { // 编码失败或请求未带关联 ID：直接沿用旧协议形态
		return data, err
	}
	if len(data) < 2 || data[0] != '{' || data[len(data)-1] != '}' { // 只有对象才能安全追加字段，数组/标量无法插入
		return nil, fmt.Errorf("protocol: correlated payload must be a JSON object")
	}
	empty := len(data) == 2
	data = data[:len(data)-1]
	if !empty { // 非空对象追加字段前先补逗号；空对象直接写入即可
		data = append(data, ',')
	}
	data = append(data, `"request_id":`...)
	data = strconv.AppendUint(data, id, 10)
	return append(data, '}'), nil
}
