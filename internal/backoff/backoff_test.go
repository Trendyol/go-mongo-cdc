package backoff

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestNew_NormalizesInvalidBounds(t *testing.T) {
	b := New(Config{
		BaseDelay:  -5 * time.Second,
		MaxDelay:   10 * time.Millisecond,
		Factor:     math.NaN(),
		MaxRetries: 2,
	})

	if b.Config.BaseDelay != 100*time.Millisecond {
		t.Errorf("BaseDelay = %v, want 100ms", b.Config.BaseDelay)
	}
	if b.Config.MaxDelay != 100*time.Millisecond {
		t.Errorf("MaxDelay = %v, want 100ms", b.Config.MaxDelay)
	}
	if b.Config.Factor != 1.0 {
		t.Errorf("Factor = %v, want 1.0", b.Config.Factor)
	}
}

func TestNextDelay_BoundedAndExponentialWithJitter(t *testing.T) {
	b := New(Config{
		BaseDelay:  10 * time.Millisecond,
		MaxDelay:   25 * time.Millisecond,
		Factor:     2.0,
		MaxRetries: 3,
	})

	expectedMin := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 25 * time.Millisecond}
	for i, minDelay := range expectedMin {
		delay, ok := b.NextDelay()
		if !ok {
			t.Fatalf("attempt %d: expected ok=true", i+1)
		}
		maxWithJitter := minDelay + minDelay/5
		if delay < minDelay || delay > maxWithJitter {
			t.Errorf("attempt %d: delay %v outside [%v, %v]", i+1, delay, minDelay, maxWithJitter)
		}
		if b.Attempts() != i+1 {
			t.Errorf("Attempts() = %d, want %d", b.Attempts(), i+1)
		}
	}

	if delay, ok := b.NextDelay(); ok || delay != 0 {
		t.Errorf("expected exhaustion (0, false), got (%v, %v)", delay, ok)
	}

	b.Reset()
	if b.Attempts() != 0 {
		t.Errorf("Attempts() after Reset = %d, want 0", b.Attempts())
	}
	if delay, ok := b.NextDelay(); !ok || delay < 10*time.Millisecond || delay > 12*time.Millisecond {
		t.Errorf("post-Reset delay = (%v, %v), want [10ms, 12ms]", delay, ok)
	}
}

func TestNextDelay_UnboundedRetriesCappedAtMaxDelay(t *testing.T) {
	b := New(Config{
		BaseDelay:  5 * time.Millisecond,
		MaxDelay:   20 * time.Millisecond,
		Factor:     2.0,
		MaxRetries: 0,
	})

	for i := range 20 {
		delay, ok := b.NextDelay()
		if !ok {
			t.Fatalf("iteration %d: unbounded backoff stopped early", i)
		}
		if delay > 24*time.Millisecond {
			t.Fatalf("iteration %d: delay %v exceeded MaxDelay + 20%% jitter (24ms)", i, delay)
		}
	}
	if StreamRetryConfig.MaxRetries != 0 {
		t.Errorf("StreamRetryConfig.MaxRetries = %d, want 0 (unbounded)", StreamRetryConfig.MaxRetries)
	}
}

func TestSleep_ExhaustionAndCancellation(t *testing.T) {
	b := New(Config{
		BaseDelay:  1 * time.Millisecond,
		MaxDelay:   2 * time.Millisecond,
		Factor:     2.0,
		MaxRetries: 1,
	})

	if err := b.Sleep(context.Background()); err != nil {
		t.Fatalf("first Sleep failed: %v", err)
	}
	if err := b.Sleep(context.Background()); !errors.Is(err, ErrMaxRetriesExceeded) {
		t.Fatalf("second Sleep error = %v, want ErrMaxRetriesExceeded", err)
	}

	slow := New(Config{
		BaseDelay:  5 * time.Second,
		MaxDelay:   10 * time.Second,
		Factor:     2.0,
		MaxRetries: 0,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := slow.Sleep(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Sleep error = %v, want context.Canceled", err)
	}
}
