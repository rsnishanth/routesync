package postgres

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestAcquireWithTimeoutFn_DistinguishesAcquireFromQueryTimeout(t *testing.T) {
	t.Run("acquire deadline exceeded returns ErrPoolAcquireTimeout and increments counter", func(t *testing.T) {
		var timeouts atomic.Int64
		conn, err := acquireWithTimeoutFn(context.Background(), func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}, 15*time.Millisecond, func() {
			timeouts.Add(1)
		})
		if conn != "" {
			t.Fatalf("expected empty conn, got %q", conn)
		}
		if !errors.Is(err, ErrPoolAcquireTimeout) {
			t.Fatalf("expected ErrPoolAcquireTimeout, got %v", err)
		}
		if timeouts.Load() != 1 {
			t.Fatalf("expected timeout counter = 1, got %d", timeouts.Load())
		}
	})

	t.Run("query timeout after acquire does not return ErrPoolAcquireTimeout or increment counter", func(t *testing.T) {
		var timeouts atomic.Int64
		conn, err := acquireWithTimeoutFn(context.Background(), func(_ context.Context) (string, error) {
			return "conn-ok", nil
		}, 50*time.Millisecond, func() {
			timeouts.Add(1)
		})
		if err != nil {
			t.Fatalf("expected acquire to succeed, got %v", err)
		}
		if conn != "conn-ok" {
			t.Fatalf("expected conn-ok, got %q", conn)
		}

		// Simulate query execution timing out after connection was already acquired.
		qctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		<-qctx.Done()
		queryErr := qctx.Err()

		if errors.Is(queryErr, ErrPoolAcquireTimeout) {
			t.Fatalf("query timeout must not match ErrPoolAcquireTimeout")
		}
		if !errors.Is(queryErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded for query timeout, got %v", queryErr)
		}
		if timeouts.Load() != 0 {
			t.Fatalf("expected timeout counter = 0 after query timeout, got %d", timeouts.Load())
		}
	})

	t.Run("parent context already expired is not misclassified as pool timeout", func(t *testing.T) {
		parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(-1*time.Millisecond))
		defer cancel()
		var timeouts atomic.Int64
		_, err := acquireWithTimeoutFn(parent, func(ctx context.Context) (string, error) {
			return "", ctx.Err()
		}, 50*time.Millisecond, func() {
			timeouts.Add(1)
		})
		if errors.Is(err, ErrPoolAcquireTimeout) {
			t.Fatalf("parent deadline must not be misclassified as ErrPoolAcquireTimeout")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if timeouts.Load() != 0 {
			t.Fatalf("expected timeout counter = 0, got %d", timeouts.Load())
		}
	})
}
