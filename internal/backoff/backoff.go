package backoff

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"math/big"
	"time"
)

// ErrMaxRetriesExceeded is returned by Sleep when MaxRetries > 0 and all retry attempts are exhausted.
var ErrMaxRetriesExceeded = errors.New("max retries exceeded")

// Config controls exponential backoff with random jitter.
// Set MaxRetries <= 0 for unbounded retries capped at MaxDelay.
type Config struct {
	BaseDelay  time.Duration
	MaxDelay   time.Duration
	Factor     float64
	MaxRetries int
}

// Backoff tracks retry attempts and computes exponentially increasing delays with jitter.
type Backoff struct {
	Config       Config
	currentDelay time.Duration
	attempts     int
}

// New creates a Backoff instance with normalized bounds.
func New(cfg Config) *Backoff {
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = 100 * time.Millisecond
	}
	if cfg.MaxDelay < cfg.BaseDelay {
		cfg.MaxDelay = cfg.BaseDelay
	}
	if cfg.Factor < 1.0 || math.IsNaN(cfg.Factor) || math.IsInf(cfg.Factor, 0) {
		cfg.Factor = 1.0
	}
	return &Backoff{
		Config:       cfg,
		currentDelay: cfg.BaseDelay,
	}
}

// NextDelay returns the next backoff duration (with up to 20% random jitter) and true,
// or (0, false) if MaxRetries > 0 and all attempts have been consumed.
func (b *Backoff) NextDelay() (time.Duration, bool) {
	if b.Config.MaxRetries > 0 && b.attempts >= b.Config.MaxRetries {
		return 0, false
	}

	delay := b.currentDelay

	maxJitter := int64(delay / 5)
	if maxJitter > 0 {
		if n, err := rand.Int(rand.Reader, big.NewInt(maxJitter)); err == nil {
			delay += time.Duration(n.Int64())
		}
	}

	next := float64(b.currentDelay) * b.Config.Factor
	if next >= float64(b.Config.MaxDelay) || math.IsInf(next, 0) || math.IsNaN(next) {
		b.currentDelay = b.Config.MaxDelay
	} else {
		b.currentDelay = time.Duration(next)
	}

	b.attempts++
	return delay, true
}

// Sleep waits for the next backoff delay or until ctx is canceled.
func (b *Backoff) Sleep(ctx context.Context) error {
	delay, ok := b.NextDelay()
	if !ok {
		return ErrMaxRetriesExceeded
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Attempts returns the number of backoff delays already issued.
func (b *Backoff) Attempts() int {
	return b.attempts
}

// Reset resets attempts and restores currentDelay to BaseDelay.
func (b *Backoff) Reset() {
	b.currentDelay = b.Config.BaseDelay
	b.attempts = 0
}

var (
	DefaultConfig = Config{
		BaseDelay:  1 * time.Second,
		MaxDelay:   5 * time.Second,
		Factor:     2.0,
		MaxRetries: 3,
	}

	FastConfig = Config{
		BaseDelay:  100 * time.Millisecond,
		MaxDelay:   2 * time.Second,
		Factor:     2.0,
		MaxRetries: 3,
	}

	SlowConfig = Config{
		BaseDelay:  5 * time.Second,
		MaxDelay:   30 * time.Second,
		Factor:     2.0,
		MaxRetries: 3,
	}

	// StreamRetryConfig retries indefinitely with exponential backoff capped at 30s
	// until the worker context is canceled.
	StreamRetryConfig = Config{
		BaseDelay:  1 * time.Second,
		MaxDelay:   30 * time.Second,
		Factor:     2.0,
		MaxRetries: 0,
	}
)
