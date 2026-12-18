package logger

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
)

const (
	ERROR = "error"
	WARN  = "warn"
	INFO  = "info"
	DEBUG = "debug"
	TRACE = "trace"
)

// LevelTrace is a custom slog level more verbose than slog.LevelDebug.
const LevelTrace = slog.LevelDebug - 4

// Logger is the structured/formatted logger interface used across go-mongo-cdc.
type Logger interface {
	Trace(message string, args ...any)
	Debug(message string, args ...any)
	Info(message string, args ...any)
	Warn(message string, args ...any)
	Error(message string, args ...any)
	Log(level string, message string, args ...any)
}

type safeLoggerProxy struct {
	inner  atomic.Pointer[Logger]
	custom atomic.Bool
}

func (p *safeLoggerProxy) current() Logger {
	if l := p.inner.Load(); l != nil {
		return *l
	}
	return newSlogLogger(os.Stdout, slog.LevelInfo)
}

func (p *safeLoggerProxy) set(l Logger, isCustom bool) {
	if l == nil {
		return
	}
	p.inner.Store(&l)
	p.custom.Store(isCustom)
}

func (p *safeLoggerProxy) Trace(message string, args ...any) { p.current().Trace(message, args...) }
func (p *safeLoggerProxy) Debug(message string, args ...any) { p.current().Debug(message, args...) }
func (p *safeLoggerProxy) Info(message string, args ...any)  { p.current().Info(message, args...) }
func (p *safeLoggerProxy) Warn(message string, args ...any)  { p.current().Warn(message, args...) }
func (p *safeLoggerProxy) Error(message string, args ...any) { p.current().Error(message, args...) }
func (p *safeLoggerProxy) Log(level, message string, args ...any) {
	p.current().Log(level, message, args...)
}

var defaultProxy = &safeLoggerProxy{}

// Log is the default package logger. It is always initialized and safe for concurrent use.
var Log Logger = defaultProxy

func init() {
	defaultProxy.set(newSlogLogger(os.Stdout, slog.LevelInfo), false)
}

// SlogLogger implements Logger backed by the standard library log/slog JSON handler.
type SlogLogger struct {
	slog *slog.Logger
}

func newSlogLogger(w io.Writer, level slog.Level) *SlogLogger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			switch a.Key {
			case slog.MessageKey:
				a.Key = "message"
			case slog.LevelKey:
				if lvl, ok := a.Value.Any().(slog.Level); ok && lvl == LevelTrace {
					a.Value = slog.StringValue("TRACE")
				}
			}
			return a
		},
	})
	return &SlogLogger{slog: slog.New(handler)}
}

// NewSlogLogger constructs a Logger backed by a JSON slog.Logger writing to w at level.
func NewSlogLogger(w io.Writer, level slog.Level) Logger {
	return newSlogLogger(w, level)
}

// GetLogger returns the currently active underlying Logger implementation.
func GetLogger() Logger {
	return defaultProxy.current()
}

// SetLogger replaces the package-level Log implementation safely for concurrent callers.
// Once a custom logger is installed via SetLogger, InitDefaultLoggerIfUnset will preserve it.
func SetLogger(l Logger) {
	if l == nil || l == defaultProxy {
		return
	}
	defaultProxy.set(l, true)
}

// InitDefaultLogger initializes the package-level JSON slog logger at the given level.
func InitDefaultLogger(logLevel string) error {
	level, err := ParseLevel(logLevel)
	if err != nil {
		return err
	}
	defaultProxy.set(newSlogLogger(os.Stdout, level), false)
	return nil
}

// InitDefaultLoggerIfUnset validates logLevel and updates the built-in JSON slog logger
// only if the caller has not explicitly installed a custom logger via SetLogger.
func InitDefaultLoggerIfUnset(logLevel string) error {
	level, err := ParseLevel(logLevel)
	if err != nil {
		return err
	}
	if !defaultProxy.custom.Load() {
		defaultProxy.set(newSlogLogger(os.Stdout, level), false)
	}
	return nil
}

// ParseLevel converts a string log level (trace, debug, info, warn, error) into a slog.Level.
func ParseLevel(level string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case ERROR:
		return slog.LevelError, nil
	case WARN, "warning":
		return slog.LevelWarn, nil
	case INFO, "":
		return slog.LevelInfo, nil
	case DEBUG:
		return slog.LevelDebug, nil
	case TRACE:
		return LevelTrace, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unknown log level: %q (must be trace, debug, info, warn, or error)", level)
	}
}

func (l *SlogLogger) Trace(message string, args ...any) {
	l.logAt(LevelTrace, message, args...)
}

func (l *SlogLogger) Debug(message string, args ...any) {
	l.logAt(slog.LevelDebug, message, args...)
}

func (l *SlogLogger) Info(message string, args ...any) {
	l.logAt(slog.LevelInfo, message, args...)
}

func (l *SlogLogger) Warn(message string, args ...any) {
	l.logAt(slog.LevelWarn, message, args...)
}

func (l *SlogLogger) Error(message string, args ...any) {
	l.logAt(slog.LevelError, message, args...)
}

func (l *SlogLogger) Log(level, message string, args ...any) {
	lvl, err := ParseLevel(level)
	if err != nil {
		lvl = slog.LevelInfo
	}
	l.logAt(lvl, message, args...)
}

func (l *SlogLogger) logAt(level slog.Level, message string, args ...any) {
	if !l.slog.Enabled(context.Background(), level) {
		return
	}
	formatted := message
	if len(args) > 0 {
		formatted = fmt.Sprintf(message, args...)
	}
	l.slog.Log(context.Background(), level, formatted)
}
