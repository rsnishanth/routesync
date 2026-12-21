package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultPoolAcquireTimeout matches architecture.md §12.
const DefaultPoolAcquireTimeout = 150 * time.Millisecond

// ErrPoolAcquireTimeout indicates that acquiring a connection from pgxpool exceeded POOL_ACQUIRE_TIMEOUT.
var ErrPoolAcquireTimeout = errors.New("db pool acquire timeout")

// AcquireWithTimeout acquires a connection from pool under a strict context deadline.
// Only when Acquire itself returns context.DeadlineExceeded (while ctx has not already expired)
// does it invoke onTimeout and return ErrPoolAcquireTimeout.
func AcquireWithTimeout(ctx context.Context, pool *pgxpool.Pool, acquireTimeout time.Duration, onTimeout func()) (*pgxpool.Conn, error) {
	return acquireWithTimeoutFn(ctx, pool.Acquire, acquireTimeout, onTimeout)
}

func acquireWithTimeoutFn[C any](ctx context.Context, acquire func(context.Context) (C, error), acquireTimeout time.Duration, onTimeout func()) (C, error) {
	if acquireTimeout <= 0 {
		acquireTimeout = DefaultPoolAcquireTimeout
	}
	acqCtx, cancel := context.WithTimeout(ctx, acquireTimeout)
	defer cancel()

	conn, err := acquire(acqCtx)
	if err != nil {
		var zero C
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			if onTimeout != nil {
				onTimeout()
			}
			return zero, ErrPoolAcquireTimeout
		}
		return zero, err
	}
	return conn, nil
}
