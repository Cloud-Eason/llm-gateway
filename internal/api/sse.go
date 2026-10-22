package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// sseWriter writes SSE to the client.
//
// It uses http.ResponseController rather than a w.(http.Flusher) type assertion:
// the assertion fails once middleware wraps the ResponseWriter (streaming output gets buffered and the client receives nothing for a long time),
// whereas ResponseController follows Unwrap() down to the underlying connection.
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

// start writes the response headers. It is deliberately deferred until the first chunk arrives: an error before that can still return
// a normal JSON error with the correct status code, which Phase 4 fallback also relies on.
func (s *sseWriter) start() {
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no") // stop Nginx from buffering SSE
	s.w.WriteHeader(http.StatusOK)
}

func (s *sseWriter) writeData(data []byte) error {
	if s.writeTimeout > 0 {
		// Refresh the write deadline before every write: lets the whole stream run for minutes while still catching slow clients that "stall and don't read".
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

// writeError reports an error after the stream has started: the status is already 200 and can't change, so all we can do is send an error event.
// The OpenAI SDK raises APIError on an event whose data contains an error field.
func (s *sseWriter) writeError(e *openai.HTTPError) error {
	b, err := json.Marshal(e.Response())
	if err != nil {
		return err
	}
	return s.writeData(b)
}

// close clears the write deadline. This is required: when the server has no global WriteTimeout it never resets the connection deadline,
// and a leftover deadline makes the next request on the same keep-alive connection fail mysteriously.
func (s *sseWriter) close() {
	if s.deadlineSet {
		_ = s.rc.SetWriteDeadline(time.Time{})
	}
}
