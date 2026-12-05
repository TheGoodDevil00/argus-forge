package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
)

// LogLevel represents structured log severity.
type LogLevel int

const (
	LevelDebug LogLevel = iota
	LevelInfo
	LevelWarning
	LevelError
	LevelCritical
)

func (l LogLevel) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarning:
		return "WARNING"
	case LevelError:
		return "ERROR"
	case LevelCritical:
		return "CRITICAL"
	default:
		return "INFO"
	}
}

// ParseLogLevel parses a log level string, returning ConfigurationError if invalid.
func ParseLogLevel(raw string) (LogLevel, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DEBUG":
		return LevelDebug, nil
	case "INFO":
		return LevelInfo, nil
	case "WARNING", "WARN":
		return LevelWarning, nil
	case "ERROR":
		return LevelError, nil
	case "CRITICAL":
		return LevelCritical, nil
	default:
		return LevelInfo, ConfigurationError(fmt.Sprintf("Unsupported log_level: %q", raw), map[string]any{
			"log_level": raw,
		})
	}
}

// LoggerConfig configures structured JSON logging.
type LoggerConfig struct {
	Name              string
	Level             LogLevel
	Service           string
	Environment       string
	Writer            io.Writer
	Clock             Clock
	IncludeStackTrace bool
}

// JsonLogger emits single-line compact UTF-8 JSON records per spec/components/errors-and-telemetry.md.
type JsonLogger struct {
	mu                sync.Mutex
	name              string
	level             LogLevel
	service           string
	environment       string
	writer            io.Writer
	clock             Clock
	includeStackTrace bool
}

// NewJsonLogger creates a JsonLogger with sensible defaults.
func NewJsonLogger(cfg LoggerConfig) *JsonLogger {
	name := cfg.Name
	if name == "" {
		name = "argus_forge"
	} else if name != "argus_forge" && !strings.HasPrefix(name, "argus_forge.") {
		name = "argus_forge." + name
	}
	service := cfg.Service
	if service == "" {
		service = "argus-forge"
	}
	env := cfg.Environment
	if env == "" {
		env = "development"
	}
	w := cfg.Writer
	if w == nil {
		w = os.Stdout
	}
	clk := cfg.Clock
	if clk == nil {
		clk = DefaultClock
	}
	return &JsonLogger{
		name:              name,
		level:             cfg.Level,
		service:           service,
		environment:       env,
		writer:            w,
		clock:             clk,
		includeStackTrace: cfg.IncludeStackTrace,
	}
}

// Child returns a named sub-logger sharing the same writer, level, service, environment, and clock.
func (l *JsonLogger) Child(name string) *JsonLogger {
	if name == "" {
		name = l.name
	} else if name != "argus_forge" && !strings.HasPrefix(name, "argus_forge.") {
		name = "argus_forge." + name
	}
	return &JsonLogger{
		name:              name,
		level:             l.level,
		service:           l.service,
		environment:       l.environment,
		writer:            l.writer,
		clock:             l.clock,
		includeStackTrace: l.includeStackTrace,
	}
}

// FormatRecord formats a single compact UTF-8 JSON log line (without trailing newline).
func (l *JsonLogger) FormatRecord(
	ctx context.Context,
	level LogLevel,
	message string,
	fields map[string]any,
	err error,
) ([]byte, error) {
	payload := map[string]any{
		"timestamp":   l.clock.UTCNow().UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
		"level":       level.String(),
		"logger":      l.name,
		"service":     l.service,
		"environment": l.environment,
		"message":     message,
	}
	if op := FromContext(ctx); op != nil && op.CorrelationID != "" {
		payload["correlation_id"] = op.CorrelationID
	}
	if len(fields) > 0 {
		payload["fields"] = maps.Clone(fields)
	}
	if err != nil {
		var ae *ArgusError
		isArgus := errors.As(err, &ae)
		traceback := err.Error()
		if l.includeStackTrace || !isArgus || ae.Code == CodeUnknown {
			traceback = string(debug.Stack())
		}
		errPayload := map[string]any{
			"type":      fmt.Sprintf("%T", err),
			"traceback": traceback,
		}
		if isArgus {
			maps.Copy(errPayload, ae.ToMap())
		} else {
			errPayload["message"] = err.Error()
		}
		payload["error"] = errPayload
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if encErr := enc.Encode(payload); encErr != nil {
		return nil, encErr
	}
	// Strip trailing newline added by json.Encoder.Encode.
	out := bytes.TrimRight(buf.Bytes(), "\n")
	return out, nil
}

// Log writes a structured log line if level >= logger's configured threshold.
func (l *JsonLogger) Log(ctx context.Context, level LogLevel, message string, fields map[string]any, err error) {
	if level < l.level {
		return
	}
	raw, fmtErr := l.FormatRecord(ctx, level, message, fields, err)
	if fmtErr != nil {
		return
	}
	line := append(raw, '\n')
	l.mu.Lock()
	_, _ = l.writer.Write(line)
	l.mu.Unlock()
}

func (l *JsonLogger) Debug(ctx context.Context, msg string, fields map[string]any) {
	l.Log(ctx, LevelDebug, msg, fields, nil)
}

func (l *JsonLogger) Info(ctx context.Context, msg string, fields map[string]any) {
	l.Log(ctx, LevelInfo, msg, fields, nil)
}

func (l *JsonLogger) Warning(ctx context.Context, msg string, fields map[string]any) {
	l.Log(ctx, LevelWarning, msg, fields, nil)
}

func (l *JsonLogger) Error(ctx context.Context, msg string, fields map[string]any, err error) {
	l.Log(ctx, LevelError, msg, fields, err)
}

// AsyncLogWriter offloads log writes to a dedicated background goroutine with bounded non-blocking queue capacity.
type AsyncLogWriter struct {
	ch      chan []byte
	writer  io.Writer
	done    chan struct{}
	once    sync.Once
	dropped atomic.Uint64
}

// NewAsyncLogWriter spawns a background writer goroutine draining up to maxQueueSize lines.
func NewAsyncLogWriter(w io.Writer, maxQueueSize int) *AsyncLogWriter {
	if w == nil {
		w = os.Stdout
	}
	if maxQueueSize < 1 {
		maxQueueSize = 10_000
	}
	aw := &AsyncLogWriter{
		ch:     make(chan []byte, maxQueueSize),
		writer: w,
		done:   make(chan struct{}),
	}
	go func() {
		defer close(aw.done)
		for line := range aw.ch {
			_, _ = aw.writer.Write(line)
		}
	}()
	return aw
}

func (aw *AsyncLogWriter) Write(p []byte) (int, error) {
	cp := make([]byte, len(p))
	copy(cp, p)
	select {
	case aw.ch <- cp:
	default:
		aw.dropped.Add(1)
	}
	return len(p), nil
}

// Dropped returns the number of log records dropped when the bounded queue was full.
func (aw *AsyncLogWriter) Dropped() uint64 {
	return aw.dropped.Load()
}

// Close flushes remaining queued log records and stops the background goroutine.
func (aw *AsyncLogWriter) Close() error {
	aw.once.Do(func() {
		close(aw.ch)
	})
	<-aw.done
	return nil
}
