package rider

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rsnishanth/routesync/internal/platform/postgres"
)

var (
	ErrNotFound      = errors.New("rider not found")
	ErrAlreadyExists = errors.New("rider email already exists")
)

// Rider represents a row in the riders table.
type Rider struct {
	ID        uuid.UUID `json:"id"`
	FullName  string    `json:"full_name"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateParams holds validated fields for creating a rider.
type CreateParams struct {
	FullName string
	Email    string
}

// PostgresStore persists riders in PostgreSQL using parameterized queries and bounded timeouts.
type PostgresStore struct {
	pool             *pgxpool.Pool
	timeout          time.Duration
	acquireTimeout   time.Duration
	onAcquireTimeout func()
}

// NewPostgresStore creates a PostgresStore using the given pool and per-query timeout.
func NewPostgresStore(pool *pgxpool.Pool, queryTimeout time.Duration) *PostgresStore {
	if queryTimeout <= 0 {
		queryTimeout = 500 * time.Millisecond
	}
	return &PostgresStore{
		pool:           pool,
		timeout:        queryTimeout,
		acquireTimeout: postgres.DefaultPoolAcquireTimeout,
	}
}

// WithAcquireTimeout configures the pool acquire deadline and timeout callback.
func (s *PostgresStore) WithAcquireTimeout(d time.Duration, onTimeout func()) *PostgresStore {
	if d > 0 {
		s.acquireTimeout = d
	}
	s.onAcquireTimeout = onTimeout
	return s
}

func (s *PostgresStore) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return postgres.AcquireWithTimeout(ctx, s.pool, s.acquireTimeout, s.onAcquireTimeout)
}

// Create inserts a new rider.
func (s *PostgresStore) Create(ctx context.Context, p CreateParams) (Rider, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Rider{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	id := uuid.New()
	const query = `
		INSERT INTO riders (id, full_name, email)
		VALUES ($1, $2, $3)
		RETURNING id, full_name, email, created_at
	`

	var r Rider
	if err := conn.QueryRow(qctx, query, id, p.FullName, p.Email).Scan(&r.ID, &r.FullName, &r.Email, &r.CreatedAt); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Rider{}, ErrAlreadyExists
		}
		return Rider{}, fmt.Errorf("insert rider: %w", err)
	}
	return r, nil
}

// GetByID returns a single rider by ID.
func (s *PostgresStore) GetByID(ctx context.Context, id uuid.UUID) (Rider, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Rider{}, err
	}
	defer conn.Release()

	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	const query = `
		SELECT id, full_name, email, created_at
		FROM riders
		WHERE id = $1
	`

	var r Rider
	if err := conn.QueryRow(qctx, query, id).Scan(&r.ID, &r.FullName, &r.Email, &r.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Rider{}, ErrNotFound
		}
		return Rider{}, fmt.Errorf("select rider: %w", err)
	}
	return r, nil
}
