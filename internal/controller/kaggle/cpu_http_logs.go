package kaggle

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"hermes/internal/contracts"
)

// CPULogEntry is private operator content, never execution or result authority.
// Time is the opaque provider timestamp, not a controller clock observation.
type CPULogEntry struct {
	Data       string          `json:"data"`
	StreamName string          `json:"stream_name"`
	Time       json.RawMessage `json:"time"`
}

// CPULogProtocolError keeps potentially private response details out of text.
type CPULogProtocolError struct{ cause error }

func (e *CPULogProtocolError) Error() string { return "CPU log protocol invalid" }
func (e *CPULogProtocolError) Unwrap() error { return e.cause }

var errCPULogBytes = errors.New("CPU log response byte limit")

func cpuLogProtocol(err error) error { return &CPULogProtocolError{cause: err} }

type cpuLogReader struct {
	body io.Reader
	left int
}

func (r *cpuLogReader) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, errCPULogBytes
	}
	if len(p) > r.left {
		p = p[:r.left]
	}
	n, err := r.body.Read(p)
	r.left -= n
	return n, cpuResponseReadError(err)
}

// ReadLogs performs one exact-version request. It neither reconnects nor
// changes provider/controller state. The caller owns cancellation/deadlines.
func (p *CPUHTTP) ReadLogs(ctx context.Context, ref Ref, emit func(CPULogEntry) error) (endReason string, resultErr error) {
	if emit == nil || ref.Validate() != nil || ref.Owner != p.cfg.Owner || ref.Slug != p.cfg.Slug || strings.ContainsAny(ref.Owner+ref.Slug, "/\\?#\r\n") || p.cfg.KnownExecution != nil && *p.cfg.KnownExecution != ref {
		return "", cpuLogProtocol(errors.New("exact bound log execution required"))
	}
	request := struct {
		cpuVersionRequest
		Wait int `json:"waitForLogsUrlSeconds"`
	}{cpuVersionRequest{UserName: ref.Owner, KernelSlug: ref.Slug, VersionLabel: "v" + strconv.FormatInt(ref.Version, 10)}, 30}
	response, err := p.api(ctx, "GetKernelSessionLogsStream", request)
	if err != nil {
		if response != nil && response.Body != nil {
			closeCPUResponse(response.Body, &err)
		}
		return "", err
	}
	var once sync.Once
	var closeErr error
	closeBody := func() { once.Do(func() { closeErr = cpuResponseCloseError(response.Body.Close()) }) }
	closed := make(chan struct{})
	stopClose := context.AfterFunc(ctx, func() { defer close(closed); closeBody() })
	defer func() {
		if !stopClose() {
			<-closed
		}
		closeBody()
		if closeErr != nil {
			resultErr = errors.Join(resultErr, closeErr)
		}
		if ctx.Err() != nil {
			resultErr = errors.Join(resultErr, ctx.Err())
		}
	}()
	if response.StatusCode != http.StatusOK {
		return "", &CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header)}
	}
	media, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil {
		return "", cpuLogProtocol(err)
	}
	reader := bufio.NewReader(&cpuLogReader{body: response.Body, left: contracts.MaxMetadataBytes})
	switch media {
	case "text/event-stream":
		endReason, resultErr = readCPULogSSE(reader, emit)
	case "application/json":
		resultErr = readCPULogArray(reader, emit)
		endReason = "eof"
	default:
		resultErr = cpuLogProtocol(errors.New("unsupported log content type"))
	}
	if resultErr == errCPULogBytes {
		return "byte_limit", nil
	}
	return endReason, resultErr
}

func readCPULogLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, err := reader.ReadSlice('\n')
		if len(line)+len(part) > contracts.MaxMessageBytes {
			return nil, cpuLogProtocol(errors.New("log frame exceeds bound"))
		}
		line = append(line, part...)
		if err == bufio.ErrBufferFull {
			continue
		}
		return line, err
	}
}

func readCPULogSSE(reader *bufio.Reader, emit func(CPULogEntry) error) (string, error) {
	var data []byte
	var event string
	frameBytes := 0
	hasData := false
	firstLine := true
	for {
		line, err := readCPULogLine(reader)
		if err != nil {
			if err == io.EOF && frameBytes == 0 && len(line) == 0 {
				return "eof", nil
			}
			if err == io.EOF {
				return "", &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
			}
			return "", err
		}
		frameBytes += len(line)
		if frameBytes > contracts.MaxMessageBytes || !utf8.Valid(line) {
			return "", cpuLogProtocol(errors.New("invalid bounded UTF-8 log frame"))
		}
		if firstLine {
			line = bytes.TrimPrefix(line, []byte{0xef, 0xbb, 0xbf})
			firstLine = false
		}
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte{'\n'}), []byte{'\r'})
		if len(line) == 0 {
			if event == "END_OF_LOG" && !hasData || bytes.Equal(data, []byte("END_OF_LOG")) || bytes.Equal(data, []byte(`"END_OF_LOG"`)) {
				return "end_of_log", nil
			}
			if hasData {
				if err := emitCPULogPayload(data, emit); err != nil {
					return "", err
				}
			}
			data, event, frameBytes, hasData = nil, "", 0, false
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := bytes.Cut(line, []byte{':'})
		value = bytes.TrimPrefix(value, []byte{' '})
		switch string(field) {
		case "data":
			if hasData {
				data = append(data, '\n')
			}
			data = append(data, value...)
			hasData = true
		case "event":
			event = string(value)
		}
	}
}

func emitCPULogPayload(raw []byte, emit func(CPULogEntry) error) error {
	if len(raw) > contracts.MaxMessageBytes || !utf8.Valid(raw) {
		return cpuLogProtocol(errors.New("log entry exceeds bound or is not UTF-8"))
	}
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte{'['}) {
		return readCPULogArray(bufio.NewReader(bytes.NewReader(raw)), emit)
	}
	var entry CPULogEntry
	if err := contracts.Decode(bytes.NewReader(raw), &entry); err != nil {
		return cpuLogProtocol(err)
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return cpuLogProtocol(errors.New("log entry must be object"))
	}
	return emit(entry)
}

func cpuLogNonspace(reader *bufio.Reader) (byte, error) {
	for {
		value, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}
		if value != ' ' && value != '\n' && value != '\r' && value != '\t' {
			return value, nil
		}
	}
}

// Read one JSON object with a hard entry bound before unmarshalling it. Nested
// timestamp values and quoted braces remain opaque JSON, not delimiters.
func readCPULogObject(reader *bufio.Reader) ([]byte, error) {
	raw := []byte{'{'}
	depth, quoted, escaped := 1, false, false
	for depth != 0 {
		value, err := reader.ReadByte()
		if err != nil {
			if err == io.EOF {
				return nil, &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
			}
			return nil, err
		}
		if len(raw) == contracts.MaxMessageBytes {
			return nil, cpuLogProtocol(errors.New("log entry exceeds bound"))
		}
		raw = append(raw, value)
		if quoted {
			if escaped {
				escaped = false
			} else if value == '\\' {
				escaped = true
			} else if value == '"' {
				quoted = false
			}
			continue
		}
		switch value {
		case '"':
			quoted = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		}
	}
	return raw, nil
}

func readCPULogArray(reader *bufio.Reader, emit func(CPULogEntry) error) error {
	first, err := cpuLogNonspace(reader)
	if err != nil {
		if err == io.EOF {
			return &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
		}
		return err
	}
	if first != '[' {
		return cpuLogProtocol(errors.New("persisted log must be array"))
	}
	value, err := cpuLogNonspace(reader)
	if err != nil {
		if err == io.EOF {
			return &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
		}
		return err
	}
	if value != ']' {
		for {
			if value != '{' {
				return cpuLogProtocol(errors.New("log array entry must be object"))
			}
			raw, err := readCPULogObject(reader)
			if err != nil {
				return err
			}
			if err := emitCPULogPayload(raw, emit); err != nil {
				return err
			}
			value, err = cpuLogNonspace(reader)
			if err != nil {
				if err == io.EOF {
					return &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
				}
				return err
			}
			if value == ']' {
				break
			}
			if value != ',' {
				return cpuLogProtocol(errors.New("invalid log array separator"))
			}
			value, err = cpuLogNonspace(reader)
			if err != nil {
				if err == io.EOF {
					return &CPUResponseReadError{cause: io.ErrUnexpectedEOF}
				}
				return err
			}
		}
	}
	_, err = cpuLogNonspace(reader)
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	return cpuLogProtocol(errors.New("trailing log response data"))
}
