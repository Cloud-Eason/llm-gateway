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
	// 读缓冲刻意设得很小（4KB）：大量并发流时每个连接的固定内存开销决定了能撑多少连接。
	// 超长行通过 readLine 拼接处理，不需要大缓冲。
	readBufferSize = 4 << 10
	maxLineBytes   = 1 << 20
)

var (
	doneMarker     = []byte("[DONE]")
	errLineTooLong = errors.New("SSE line exceeds limit")
)

// sseStream 解析上游 SSE 响应。遵循 SSE 规范的子集：
// data 多行拼接、空行分派事件、":" 开头的注释（DeepSeek 排队时会发 ": keep-alive"）、event 字段。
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
			// 不像正常 chunk：可能是流中途的 {"error": {...}}。
			// 只在这种情况下才做第二次解析，正常 chunk 走热路径只解析一次。
			var er openai.ErrorResponse
			if json.Unmarshal(data, &er) == nil && er.Error.Message != "" {
				s.done = true
				return nil, s.eventError(data)
			}
			continue // 未知的空事件，跳过
		}
		chunk.Raw = data // data 每次都是新分配的切片，可以安全持有
		return &chunk, nil
	}
}

func (s *sseStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		// 在读到 EOF 之前关闭 body，HTTP/1.1 下会直接关闭 TCP 连接，上游随即停止生成。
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

// readEvent 读取一个完整的 SSE 事件，返回 event 名称和 data 内容。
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
			case len(line) == 0: // 空行：事件结束
				if hasData {
					return event, data, nil
				}
				event = ""
			case line[0] == ':': // 注释 / 心跳，忽略
			default:
				field, value, _ := bytes.Cut(line, []byte(":"))
				value = bytes.TrimPrefix(value, []byte(" "))
				switch string(field) {
				case "data":
					if hasData {
						data = append(data, '\n')
					}
					data = append(data, value...) // 拷贝：line 引用的是 bufio 内部缓冲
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

// readLine 读一行（含换行符）。超过缓冲区的长行会被拼接，总长度受 maxLineBytes 限制。
// 注意：返回值可能引用 bufio 的内部缓冲，下次读取前必须拷贝走。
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
