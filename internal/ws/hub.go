package ws

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/metrics"
)

const defaultWriteTimeout = 5 * time.Second

// UserKey uniquely identifies a WebSocket recipient by role and UUID.
type UserKey struct {
	Role auth.Role
	ID   uuid.UUID
}

// ClientConfig tunes per-connection buffering, ping/pong heartbeats, and connection caps.
type ClientConfig struct {
	SendBuffer      int
	PingInterval    time.Duration
	PongTimeout     time.Duration
	MaxConnsPerUser int
	MaxTotalConns   int
}

// Hub maintains active WebSocket connections for a single RouteSync instance.
type Hub struct {
	logger  *slog.Logger
	metrics *metrics.Metrics
	cfg     ClientConfig

	mu      sync.RWMutex
	clients map[UserKey]map[uuid.UUID]*Client
	wg      sync.WaitGroup
}

// SetMetrics attaches Prometheus metrics to the WebSocket hub.
func (h *Hub) SetMetrics(m *metrics.Metrics) {
	h.metrics = m
}

// NewHub constructs an in-process WebSocket Hub.
func NewHub(logger *slog.Logger, cfg ClientConfig) *Hub {
	if cfg.SendBuffer <= 0 {
		cfg.SendBuffer = 64
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 20 * time.Second
	}
	if cfg.PongTimeout <= 0 {
		cfg.PongTimeout = 30 * time.Second
	}
	if cfg.MaxConnsPerUser <= 0 {
		cfg.MaxConnsPerUser = 5
	}
	if cfg.MaxTotalConns <= 0 {
		cfg.MaxTotalConns = 2000
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Hub{
		logger:  logger,
		cfg:     cfg,
		clients: make(map[UserKey]map[uuid.UUID]*Client),
	}
}

// Client represents a single live WebSocket connection with one writer goroutine.
type Client struct {
	hub    *Hub
	connID uuid.UUID
	key    UserKey
	conn   *websocket.Conn
	send   chan []byte

	done      chan struct{}
	closeOnce sync.Once
}

// Serve upgrades management for an already-accepted WebSocket connection, registering it
// with the Hub and running reader, writer, and ping/pong heartbeat loops until disconnect or ctx cancellation.
func (h *Hub) Serve(ctx context.Context, key UserKey, conn *websocket.Conn) {
	c := &Client{
		hub:    h,
		connID: uuid.New(),
		key:    key,
		conn:   conn,
		send:   make(chan []byte, h.cfg.SendBuffer),
		done:   make(chan struct{}),
	}

	h.register(c)
	h.wg.Add(1)
	defer func() {
		c.close(websocket.StatusNormalClosure, "")
		h.unregister(c)
		h.wg.Done()
	}()

	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var loops sync.WaitGroup
	loops.Add(2)

	// Writer goroutine drains bounded send channel.
	go func() {
		defer loops.Done()
		for {
			select {
			case <-c.done:
				return
			case <-connCtx.Done():
				return
			case payload := <-c.send:
				wctx, wcancel := context.WithTimeout(connCtx, defaultWriteTimeout)
				err := c.conn.Write(wctx, websocket.MessageText, payload)
				wcancel()
				if err != nil {
					h.logger.Debug("ws write failed", "role", string(c.key.Role), "user_id", c.key.ID.String(), "error", err)
					c.close(websocket.StatusGoingAway, "write failed")
					cancel()
					return
				}
			}
		}
	}()

	// Heartbeat goroutine sends periodic pings and enforces PongTimeout.
	go func() {
		defer loops.Done()
		ticker := time.NewTicker(h.cfg.PingInterval)
		defer ticker.Stop()

		for {
			select {
			case <-c.done:
				return
			case <-connCtx.Done():
				return
			case <-ticker.C:
				pctx, pcancel := context.WithTimeout(connCtx, h.cfg.PongTimeout)
				err := c.conn.Ping(pctx)
				pcancel()
				if err != nil {
					h.logger.Debug("ws ping/pong timeout", "role", string(c.key.Role), "user_id", c.key.ID.String(), "error", err)
					c.close(websocket.StatusGoingAway, "pong timeout")
					cancel()
					return
				}
			}
		}
	}()

	// Reader loop processes control frames (including Pong & Close) and detects client disconnects.
	for {
		_, _, err := c.conn.Read(connCtx)
		if err != nil {
			cancel()
			break
		}
	}

	c.close(websocket.StatusNormalClosure, "")
	loops.Wait()
}

// Send performs a non-blocking enqueue to all live connections for key.
// It returns:
//   - hasLive: true if at least one connection was registered for key.
//   - allEnqueued: true if every live connection accepted the message without overflow.
//
// If a client's outbound buffer is full, that connection is closed with code 1013 (Try Again Later)
// asynchronously so callers (such as the outbox dispatcher) never block.
func (h *Hub) Send(key UserKey, payload []byte) (hasLive bool, allEnqueued bool) {
	h.mu.RLock()
	bucket := h.clients[key]
	if len(bucket) == 0 {
		h.mu.RUnlock()
		return false, true
	}
	targets := make([]*Client, 0, len(bucket))
	for _, c := range bucket {
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	allEnqueued = true
	for _, c := range targets {
		select {
		case <-c.done:
			allEnqueued = false
		case c.send <- payload:
		default:
			allEnqueued = false
			h.logger.Warn("ws client send buffer full; closing with 1013",
				"role", string(c.key.Role),
				"user_id", c.key.ID.String(),
			)
			go c.close(websocket.StatusTryAgainLater, "slow client")
		}
	}
	return true, allEnqueued
}

// CloseAll sends close frame 1001 (Going Away) to all active connections and waits for
// their goroutines to exit or ctx to expire.
func (h *Hub) CloseAll(ctx context.Context, code websocket.StatusCode, reason string) error {
	h.mu.RLock()
	var targets []*Client
	for _, bucket := range h.clients {
		for _, c := range bucket {
			targets = append(targets, c)
		}
	}
	h.mu.RUnlock()

	var closeWG sync.WaitGroup
	for _, c := range targets {
		closeWG.Add(1)
		go func(cl *Client) {
			defer closeWG.Done()
			cl.close(code, reason)
		}(c)
	}

	done := make(chan struct{})
	go func() {
		closeWG.Wait()
		h.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ConnectionCount returns the total number of live WebSocket connections.
func (h *Hub) ConnectionCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.countLocked()
}

// CanAccept reports whether a new WebSocket connection for key is within per-user and global caps.
func (h *Hub) CanAccept(key UserKey) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.cfg.MaxTotalConns > 0 && h.countLocked() >= h.cfg.MaxTotalConns {
		return false
	}
	if h.cfg.MaxConnsPerUser > 0 && len(h.clients[key]) >= h.cfg.MaxConnsPerUser {
		return false
	}
	return true
}

func (h *Hub) register(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	bucket, ok := h.clients[c.key]
	if !ok {
		bucket = make(map[uuid.UUID]*Client)
		h.clients[c.key] = bucket
	}
	bucket[c.connID] = c
	h.metrics.SetWSConnections(h.countLocked())
	h.logger.Info("ws client connected", "role", string(c.key.Role), "user_id", c.key.ID.String())
}

func (h *Hub) unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	bucket, ok := h.clients[c.key]
	if !ok {
		return
	}
	if _, exists := bucket[c.connID]; exists {
		delete(bucket, c.connID)
		if len(bucket) == 0 {
			delete(h.clients, c.key)
		}
	}
	h.metrics.SetWSConnections(h.countLocked())
	h.logger.Info("ws client disconnected", "role", string(c.key.Role), "user_id", c.key.ID.String())
}

func (h *Hub) countLocked() int {
	total := 0
	for _, bucket := range h.clients {
		total += len(bucket)
	}
	return total
}

func wsCloseCodeLabel(code websocket.StatusCode) string {
	switch code {
	case websocket.StatusGoingAway:
		return "1001"
	case websocket.StatusTryAgainLater:
		return "1013"
	case websocket.StatusInternalError:
		return "1011"
	default:
		return "normal"
	}
}

func (c *Client) close(code websocket.StatusCode, reason string) {
	c.closeOnce.Do(func() {
		close(c.done)
		c.hub.metrics.IncWSClosed(wsCloseCodeLabel(code))
		if reason == "pong timeout" {
			_ = c.conn.CloseNow()
			return
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = c.conn.Close(code, reason)
		}()
		timer := time.NewTimer(1 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			_ = c.conn.CloseNow()
		}
	})
}
