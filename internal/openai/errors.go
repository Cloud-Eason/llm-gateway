package openai

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"
)

// Values of type in the OpenAI error schema.
const (
	ErrTypeInvalidRequest = "invalid_request_error"
	ErrTypeAuthentication = "authentication_error"
	ErrTypePermission     = "permission_error"
	ErrTypeRateLimit      = "rate_limit_error"
	ErrTypeAPI            = "api_error"
	// ErrTypeInsufficientQuota matches OpenAI: when quota is exhausted, both type and code are insufficient_quota.
	ErrTypeInsufficientQuota = "insufficient_quota"
)

// APIError is compatible with OpenAI's error object.
type APIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Param   string `json:"param,omitempty"`
	Code    string `json:"code,omitempty"`
}

// ErrorResponse is the outer {"error": {...}} wrapper.
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// HTTPError is the gateway's unified internal error representation: HTTP status code + OpenAI-compatible error body.
// The auth (401/403) and rate-limit (429) middlewares reuse it too, keeping the error format consistent end to end.
type HTTPError struct {
	Status     int
	Type       string
	Code       string
	Param      string
	Message    string
	RetryAfter time.Duration
	Err        error // internal cause; logged only, never returned to the client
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

// Response returns the error body written to the client.
func (e *HTTPError) Response() ErrorResponse {
	return ErrorResponse{Error: APIError{Message: e.Message, Type: e.Type, Param: e.Param, Code: e.Code}}
}

// WriteError writes the error as JSON, with a Retry-After header when needed.
func WriteError(w http.ResponseWriter, e *HTTPError) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	if e.RetryAfter > 0 {
		h.Set("Retry-After", strconv.Itoa(int(math.Ceil(e.RetryAfter.Seconds()))))
	}
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(e.Response())
}
