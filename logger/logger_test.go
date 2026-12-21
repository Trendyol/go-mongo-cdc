package logger

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func TestParseLevel(t *testing.T) {
	tests := []struct {
		input   string
		want    slog.Level
		wantErr bool
	}{
		{input: "", want: slog.LevelInfo},
		{input: "info", want: slog.LevelInfo},
		{input: " INFO ", want: slog.LevelInfo},
		{input: "debug", want: slog.LevelDebug},
		{input: "trace", want: LevelTrace},
		{input: "warn", want: slog.LevelWarn},
		{input: "warning", want: slog.LevelWarn},
		{input: "error", want: slog.LevelError},
		{input: "ERROR", want: slog.LevelError},
		{input: "fatal", wantErr: true},
		{input: "unknown", wantErr: true},
	}

	for _, tc := range tests {
		got, err := ParseLevel(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseLevel(%q) expected error, got nil (level=%v)", tc.input, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseLevel(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseLevel(%q) = %v, want %v", tc.input, got, tc.want)
		}
	}
}

func TestSlogLogger_LevelsAndJSONFormat(t *testing.T) {
	var buf bytes.Buffer
	l := NewSlogLogger(&buf, LevelTrace)

	l.Trace("trace %d", 1)
	l.Debug("debug %s", "two")
	l.Info("info")
	l.Warn("warn %d", 3)
	l.Error("error %s", "four")
	l.Log("warn", "via log %d", 5)
	l.Log("invalid-level", "fallback %d", 6)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 7 {
		t.Fatalf("got %d log lines, want 7:\n%s", len(lines), buf.String())
	}

	expectedMessages := []string{
		"trace 1",
		"debug two",
		"info",
		"warn 3",
		"error four",
		"via log 5",
		"fallback 6",
	}

	for i, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("line %d is not valid JSON: %v (line=%q)", i, err, line)
		}
		if entry["message"] != expectedMessages[i] {
			t.Errorf("line %d message = %v, want %q", i, entry["message"], expectedMessages[i])
		}
		if _, hasMsg := entry["msg"]; hasMsg {
			t.Errorf("line %d unexpectedly contains 'msg' key instead of 'message'", i)
		}
		if i == 0 && entry["level"] != "TRACE" {
			t.Errorf("trace line level = %v, want TRACE", entry["level"])
		}
	}
}

func TestSlogLogger_LevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	l := NewSlogLogger(&buf, slog.LevelWarn)

	l.Trace("ignored")
	l.Debug("ignored")
	l.Info("ignored")
	l.Warn("kept warn")
	l.Error("kept error")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines at warn level, want 2:\n%s", len(lines), buf.String())
	}
}

func TestInitDefaultLoggerAndSetLogger_ConcurrentSafe(t *testing.T) {
	t.Cleanup(func() {
		_ = InitDefaultLogger(INFO)
	})

	if err := InitDefaultLogger("invalid"); err == nil {
		t.Fatal("expected error for invalid log level")
	}
	if err := InitDefaultLogger(DEBUG); err != nil {
		t.Fatalf("unexpected error for debug level: %v", err)
	}

	// Custom logger installed via SetLogger must survive InitDefaultLoggerIfUnset
	// and GetLogger() must allow clean restoration.
	prev := GetLogger()
	customBuf := &syncBuffer{}
	customLogger := NewSlogLogger(customBuf, slog.LevelInfo)
	SetLogger(customLogger)
	if err := InitDefaultLoggerIfUnset(ERROR); err != nil {
		t.Fatalf("InitDefaultLoggerIfUnset failed: %v", err)
	}
	Log.Info("preserved custom logger")
	if !strings.Contains(customBuf.String(), "preserved custom logger") {
		t.Errorf("InitDefaultLoggerIfUnset clobbered custom logger: %q", customBuf.String())
	}
	SetLogger(prev)

	// Nil and defaultProxy self-assignment must be no-ops.
	SetLogger(nil)
	SetLogger(Log)

	var wg sync.WaitGroup
	bufs := make([]*syncBuffer, 8)
	for i := range bufs {
		bufs[i] = &syncBuffer{}
	}

	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			SetLogger(NewSlogLogger(bufs[id], slog.LevelInfo))
			Log.Info("concurrent message %d", id)
		}(i)
	}
	wg.Wait()

	_ = InitDefaultLogger(INFO)
	totalLogged := 0
	for _, b := range bufs {
		if b.String() != "" {
			totalLogged++
		}
	}
	if totalLogged == 0 {
		t.Fatal("expected at least one concurrent log message to be recorded")
	}
}
