package ws

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rsnishanth/routesync/internal/auth"
)

const (
	ticketKeyPrefix = "ws:ticket:"
	ticketNumBytes  = 32
)

// ErrInvalidTicket indicates a missing, expired, malformed, or already-used ticket.
var ErrInvalidTicket = errors.New("invalid or expired websocket ticket")

// TicketClaims holds the identity bound to a single-use WebSocket ticket.
type TicketClaims struct {
	Role   auth.Role `json:"role"`
	UserID uuid.UUID `json:"user_id"`
}

// TicketStore issues and atomically redeems single-use WebSocket tickets in Redis.
type TicketStore struct {
	client    *goredis.Client
	ttl       time.Duration
	opTimeout time.Duration
}

// NewTicketStore creates a Redis-backed TicketStore.
func NewTicketStore(client *goredis.Client, ttl, opTimeout time.Duration) *TicketStore {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	if opTimeout <= 0 {
		opTimeout = 50 * time.Millisecond
	}
	return &TicketStore{
		client:    client,
		ttl:       ttl,
		opTimeout: opTimeout,
	}
}

// Issue generates a CSPRNG single-use ticket bound to (role, userID) and stores it in Redis with TTL.
// Never log the returned ticket value.
func (s *TicketStore) Issue(ctx context.Context, role auth.Role, userID uuid.UUID) (string, int, error) {
	if role != auth.RoleRider && role != auth.RoleDriver {
		return "", 0, fmt.Errorf("unsupported websocket role: %s", role)
	}

	raw := make([]byte, ticketNumBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", 0, fmt.Errorf("generate ticket entropy: %w", err)
	}
	ticket := base64.RawURLEncoding.EncodeToString(raw)

	payload, err := json.Marshal(TicketClaims{
		Role:   role,
		UserID: userID,
	})
	if err != nil {
		return "", 0, fmt.Errorf("marshal ticket payload: %w", err)
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	if err := s.client.Set(rctx, ticketKeyPrefix+ticket, payload, s.ttl).Err(); err != nil {
		return "", 0, fmt.Errorf("store websocket ticket: %w", err)
	}
	return ticket, int(s.ttl.Seconds()), nil
}

// Redeem atomically fetches and deletes the ticket via GETDEL.
// Missing, expired, or reused tickets return ErrInvalidTicket.
// Never log the ticket value.
func (s *TicketStore) Redeem(ctx context.Context, ticket string) (TicketClaims, error) {
	if ticket == "" {
		return TicketClaims{}, ErrInvalidTicket
	}

	rctx, cancel := context.WithTimeout(ctx, s.opTimeout)
	defer cancel()

	val, err := s.client.GetDel(rctx, ticketKeyPrefix+ticket).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return TicketClaims{}, ErrInvalidTicket
		}
		return TicketClaims{}, fmt.Errorf("redeem websocket ticket: %w", err)
	}

	var claims TicketClaims
	if err := json.Unmarshal([]byte(val), &claims); err != nil {
		return TicketClaims{}, ErrInvalidTicket
	}
	if (claims.Role != auth.RoleRider && claims.Role != auth.RoleDriver) || claims.UserID == uuid.Nil {
		return TicketClaims{}, ErrInvalidTicket
	}
	return claims, nil
}
