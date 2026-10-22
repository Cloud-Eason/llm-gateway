package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// sseWriter 负责向客户端写 SSE。
//
// 用 http.ResponseController 而不是 w.(http.Flusher) 类型断言：
// 中间件包装 ResponseWriter 后类型断言会失败（流式输出被缓冲、客户端迟迟收不到数据），
// ResponseController 会沿着 Unwrap() 找到底层连接。
type sseWriter struct {
	w            http.ResponseWriter
	rc           *http.ResponseController
	writeTimeout time.Duration
	buf          []byte
	deadlineSet  bool
}

func newSSEWriter(w http.ResponseWriter, writeTimeout time.Duration) *sseWriter {
	return &sseWriter{w: w, rc: http.NewResponseController(w), writeTimeout: writeTimeout}
}

// start 写出响应头。刻意延迟到拿到第一个 chunk 时才调用：在此之前出错仍然可以返回
// 正常的 JSON 错误和正确的状态码，Phase 4 的 fallback 也依赖这一点。
func (s *sseWriter) start() {
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no") // 禁止 Nginx 缓冲 SSE
	s.w.WriteHeader(http.StatusOK)
}

func (s *sseWriter) writeData(data []byte) error {
	if s.writeTimeout > 0 {
		// 每次写之前刷新写超时：既允许整个流持续几分钟，又能识别"卡住不读"的慢客户端。
		if err := s.rc.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err == nil {
			s.deadlineSet = true
		}
	}
	s.buf = append(s.buf[:0], "data: "...)
	s.buf = append(s.buf, data...)
	s.buf = append(s.buf, '\n', '\n')
	if _, err := s.w.Write(s.buf); err != nil {
		return err
	}
	return s.rc.Flush()
}

func (s *sseWriter) writeDone() error { return s.writeData([]byte("[DONE]")) }

// writeError 在流已经开始后报告错误：状态码已经是 200 无法更改，只能发一个 error 事件。
// OpenAI SDK 遇到 data 中带 error 字段的事件会抛出 APIError。
func (s *sseWriter) writeError(e *openai.HTTPError) error {
	b, err := json.Marshal(e.Response())
	if err != nil {
		return err
	}
	return s.writeData(b)
}

// close 清除写超时。必须做：server 未设置全局 WriteTimeout 时不会重置连接的 deadline，
// 遗留的 deadline 会让同一 keep-alive 连接上的下一个请求莫名失败。
func (s *sseWriter) close() {
	if s.deadlineSet {
		_ = s.rc.SetWriteDeadline(time.Time{})
	}
}
