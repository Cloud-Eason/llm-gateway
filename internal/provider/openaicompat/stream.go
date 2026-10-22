package openaicompat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

const (
	// The read buffer is deliberately small (4KB): with many concurrent streams, the fixed per-connection memory cost determines how many connections fit.
	// Overlong lines are stitched together by readLine, so a large buffer is unnecessary.
	readBufferSize = 4 << 10
	maxLineBytes   = 1 << 20
)

var (
	doneMarker     = []byte("[DONE]")
	errLineTooLong = errors.New("SSE line exceeds limit")
)

// sseStream parses an upstream SSE response. It follows a subset of the SSE spec:
// multi-line data concatenation, blank line dispatches the event, comments starting with ":" (DeepSeek sends ": keep-alive" while queuing), and the event field.
type sseStream struct {
	ctx       context.Context
	provider  string
	body      io.ReadCloser
	r         *bufio.Reader
	done      bool
	closeOnce sync.Once
}

func newSSEStream(ctx context.Context, providerName string, body io.ReadCloser) *sseStream {
	return &sseStream{
		ctx:      ctx,
		provider: providerName,
		body:     body,
		r:        bufio.NewReaderSize(body, readBufferSize),
	}
}

func (s *sseStream) Recv() (*openai.ChatCompletionChunk, error) {
	if s.done {
		return nil, io.EOF
	}
	for {
		event, data, err := s.readEvent()
		if err != nil {
			s.done = true
			return nil, s.readError(err)
		}
		if bytes.Equal(data, doneMarker) {
			s.done = true
			return nil, io.EOF
		}
		if event == "error" {
			s.done = true
			return nil, s.eventError(data)
		}

		var chunk openai.ChatCompletionChunk
		if err := json.Unmarshal(data, &chunk); err != nil {
			s.done = true
			return nil, &provider.UpstreamError{Provider: s.provider, Kind: provider.KindProtocol, Message: "invalid SSE chunk", Err: err}
		}
		if chunk.ID == "" && len(chunk.Choices) == 0 && chunk.Usage == nil {
			// Doesn't look like a normal chunk: possibly a mid-stream {"error": {...}}.
			// Only in this case is a second parse done; normal chunks take the hot path and are parsed once.
			var er openai.ErrorResponse
			if json.Unmarshal(data, &er) == nil && er.Error.Message != "" {
				s.done = true
				return nil, s.eventError(data)
			}
			continue // unknown empty event; skip
		}
		chunk.Raw = data // data is a freshly allocated slice each time, safe to retain
		return &chunk, nil
	}
}

func (s *sseStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		// Closing the body before EOF closes the TCP connection under HTTP/1.1, so the upstream stops generating immediately.
		err = s.body.Close()
	})
	return err
}

func (s *sseStream) readError(err error) error {
	if s.ctx.Err() != nil {
		return provider.FromContext(s.provider, s.ctx, err)
	}
	switch {
	case errors.Is(err, io.EOF):
		return &provider.UpstreamError{Provider: s.provider, Kind: provider.KindConnection, Message: "upstream closed the stream before [DONE]"}
	case errors.Is(err, errLineTooLong):
		return &provider.UpstreamError{Provider: s.provider, Kind: provider.KindProtocol, Err: err}
	}
	kind := provider.KindConnection
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		kind = provider.KindTimeout
	}
	return &provider.UpstreamError{Provider: s.provider, Kind: kind, Err: err}
}

func (s *sseStream) eventError(data []byte) error {
	msg := string(bytes.TrimSpace(data))
	var er openai.ErrorResponse
	if json.Unmarshal(data, &er) == nil && er.Error.Message != "" {
		msg = er.Error.Message
	}
	return &provider.UpstreamError{Provider: s.provider, Kind: provider.KindServer, Message: "error event in stream: " + msg}
}

// readEvent reads one complete SSE event and returns the event name and data.
func (s *sseStream) readEvent() (string, []byte, error) {
	var (
		event   string
		data    []byte
		hasData bool
	)
	for {
		line, err := s.readLine()
		if len(line) > 0 {
			line = bytes.TrimRight(line, "\r\n")
			switch {
			case len(line) == 0: // blank line: end of event
				if hasData {
					return event, data, nil
				}
				event = ""
			case line[0] == ':': // comment / heartbeat; ignore
			default:
				field, value, _ := bytes.Cut(line, []byte(":"))
				value = bytes.TrimPrefix(value, []byte(" "))
				switch string(field) {
				case "data":
					if hasData {
						data = append(data, '\n')
					}
					data = append(data, value...) // copy: line references bufio's internal buffer
					hasData = true
				case "event":
					event = string(value)
				}
			}
		}
		if err != nil {
			if hasData && errors.Is(err, io.EOF) {
				return event, data, nil
			}
			return "", nil, err
		}
	}
}

// readLine reads one line (including the newline). Lines longer than the buffer are stitched together, with total length bounded by maxLineBytes.
// Note: the result may reference bufio's internal buffer and must be copied before the next read.
func (s *sseStream) readLine() ([]byte, error) {
	line, err := s.r.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return line, err
	}
	full := append(make([]byte, 0, 2*len(line)), line...)
	for errors.Is(err, bufio.ErrBufferFull) {
		if len(full) > maxLineBytes {
			return nil, errLineTooLong
		}
		line, err = s.r.ReadSlice('\n')
		full = append(full, line...)
	}
	return full, err
}
