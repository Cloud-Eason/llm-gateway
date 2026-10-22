package openai

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"
)

// OpenAI error schema 中的 type 取值。
const (
	ErrTypeInvalidRequest = "invalid_request_error"
	ErrTypeAuthentication = "authentication_error"
	ErrTypePermission     = "permission_error"
	ErrTypeRateLimit      = "rate_limit_error"
	ErrTypeAPI            = "api_error"
	// ErrTypeInsufficientQuota 与 OpenAI 一致：配额耗尽时 type 和 code 都是 insufficient_quota。
	ErrTypeInsufficientQuota = "insufficient_quota"
)

// APIError 与 OpenAI 的 error 对象兼容。
type APIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Param   string `json:"param,omitempty"`
	Code    string `json:"code,omitempty"`
}

// ErrorResponse 是 {"error": {...}} 外层结构。
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// HTTPError 是网关内部统一的错误表示：HTTP 状态码 + OpenAI 兼容的错误体。
// 后续的认证（401/403）、限流（429）中间件也复用它，保证全链路错误格式一致。
type HTTPError struct {
	Status     int
	Type       string
	Code       string
	Param      string
	Message    string
	RetryAfter time.Duration
	Err        error // 内部原因，只记日志，不返回给客户端
}

func NewHTTPError(status int, typ, code, msg string) *HTTPError {
	return &HTTPError{Status: status, Type: typ, Code: code, Message: msg}
}

func (e *HTTPError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%d %s: %s: %v", e.Status, e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Message)
}

func (e *HTTPError) Unwrap() error { return e.Err }

// Response 返回写给客户端的错误体。
func (e *HTTPError) Response() ErrorResponse {
	return ErrorResponse{Error: APIError{Message: e.Message, Type: e.Type, Param: e.Param, Code: e.Code}}
}

// WriteError 以 JSON 形式写出错误，必要时带 Retry-After 头。
func WriteError(w http.ResponseWriter, e *HTTPError) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	if e.RetryAfter > 0 {
		h.Set("Retry-After", strconv.Itoa(int(math.Ceil(e.RetryAfter.Seconds()))))
	}
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(e.Response())
}
