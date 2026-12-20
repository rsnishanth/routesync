package ws_test

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/httpapi"
	"github.com/rsnishanth/routesync/internal/observability"
	redisplatform "github.com/rsnishanth/routesync/internal/platform/redis"
	"github.com/rsnishanth/routesync/internal/ws"
)

func rawWSUpgrade(t *testing.T, addr, path string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial raw tcp: %v", err)
	}
	key := "dGhlIHNhbXBsZSBub25jZQ=="
	req := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", path, addr, key)
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write upgrade req: %v", err)
	}
	br := bufio.NewReader(conn)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, "101") {
		t.Fatalf("expected 101 upgrade, got %q (err=%v)", statusLine, err)
	}
	h := sha1.New()
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	_ = base64.StdEncoding.EncodeToString(h.Sum(nil))
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read headers: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	return conn, br
}

func readCloseCodeFromRaw(conn net.Conn, br *bufio.Reader, timeout time.Duration) (uint16, bool) {
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	for {
		hdr := make([]byte, 2)
		if _, err := io.ReadFull(br, hdr); err != nil {
			return 0, false
		}
		opcode := hdr[0] & 0x0F
		length := uint64(hdr[1] & 0x7F)
		switch length {
		case 126:
			ext := make([]byte, 2)
			if _, err := io.ReadFull(br, ext); err != nil {
				return 0, false
			}
			length = uint64(binary.BigEndian.Uint16(ext))
		case 127:
			ext := make([]byte, 8)
			if _, err := io.ReadFull(br, ext); err != nil {
				return 0, false
			}
			length = binary.BigEndian.Uint64(ext)
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			return 0, false
		}
		if opcode == 0x8 && len(payload) >= 2 { // Close frame
			return binary.BigEndian.Uint16(payload[:2]), true
		}
	}
}

func TestTicketStore_SingleUseAndExpiry_Integration(t *testing.T) {
	redisAddr := os.Getenv("ROUTESYNC_TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("ROUTESYNC_TEST_REDIS_ADDR not set; skipping Redis WS ticket test")
	}

	ctx := context.Background()
	rdb, err := redisplatform.New(ctx, redisplatform.Config{Addr: redisAddr})
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer rdb.Close()

	// Single-use via Redis + HTTP endpoint returns 401 on second redemption.
	tickets := ws.NewTicketStore(rdb, 30*time.Second, 500*time.Millisecond)
	hub := ws.NewHub(observability.NewLogger(io.Discard, 0, "ws-test"), ws.ClientConfig{
		SendBuffer:   8,
		PingInterval: 10 * time.Second,
		PongTimeout:  10 * time.Second,
	})
	signer, _ := auth.NewHMACSigner([]byte("0123456789abcdef0123456789abcdef"), 15*time.Minute)
	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:    observability.NewLogger(io.Discard, 0, "ws-test"),
		Postgres:  httpapi.PingerFunc(func(context.Context) error { return nil }),
		Redis:     httpapi.PingerFunc(func(context.Context) error { return nil }),
		Verifier:  signer,
		WSTickets: tickets,
		WSHub:     hub,
	})
	srv := httptest.NewServer(router)
	defer srv.Close()

	userID := uuid.New()
	tok, _, err := tickets.Issue(ctx, auth.RoleRider, userID)
	if err != nil {
		t.Fatalf("issue ticket: %v", err)
	}

	// First redemption succeeds (upgrade).
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws?ticket=" + tok
	c1, resp1, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("expected first ticket dial to succeed, got err=%v resp=%v", err, resp1)
	}
	_ = c1.Close(websocket.StatusNormalClosure, "done")

	// Second redemption returns 401 before upgrade.
	_, resp2, err := websocket.Dial(ctx, wsURL, nil)
	if err == nil || resp2 == nil || resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on ticket reuse, got err=%v resp=%v", err, resp2)
	}

	// Expired ticket returns 401.
	shortTickets := ws.NewTicketStore(rdb, 150*time.Millisecond, 500*time.Millisecond)
	expTok, _, err := shortTickets.Issue(ctx, auth.RoleDriver, uuid.New())
	if err != nil {
		t.Fatalf("issue short ticket: %v", err)
	}
	time.Sleep(250 * time.Millisecond)
	if _, err := shortTickets.Redeem(ctx, expTok); !errors.Is(err, ws.ErrInvalidTicket) {
		t.Fatalf("expected ErrInvalidTicket for expired ticket, got %v", err)
	}
	expURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/ws?ticket=" + expTok
	_, resp3, err := websocket.Dial(ctx, expURL, nil)
	if err == nil || resp3 == nil || resp3.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on expired ticket, got err=%v resp=%v", err, resp3)
	}
}

func TestHub_SlowClient1013_AndHealthyClientUnaffected(t *testing.T) {
	logger := observability.NewLogger(io.Discard, 0, "ws-slow-test")
	hub := ws.NewHub(logger, ws.ClientConfig{
		SendBuffer:   2,
		PingInterval: 10 * time.Second,
		PongTimeout:  10 * time.Second,
	})

	slowUser := ws.UserKey{Role: auth.RoleRider, ID: uuid.New()}
	goodUser := ws.UserKey{Role: auth.RoleDriver, ID: uuid.New()}

	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		hub.Serve(context.Background(), slowUser, conn)
	})
	mux.HandleFunc("/good", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		hub.Serve(context.Background(), goodUser, conn)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	// Connect slow raw socket and never read while flooding.
	slowConn, slowBr := rawWSUpgrade(t, addr, "/slow")
	defer slowConn.Close()

	// Connect healthy coder/websocket client.
	goodConn, _, err := websocket.Dial(context.Background(), "ws://"+addr+"/good", nil)
	if err != nil {
		t.Fatalf("dial good client: %v", err)
	}
	defer goodConn.Close(websocket.StatusNormalClosure, "")

	// Wait until both registered.
	deadline := time.Now().Add(1 * time.Second)
	for hub.ConnectionCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	// Overflow slow client's buffer (cap=2) with large payloads so TCP send doesn't drain everything.
	big := []byte(strings.Repeat("x", 64))
	sawOverflow := false
	for i := 0; i < 20; i++ {
		_, ok := hub.Send(slowUser, big)
		if !ok {
			sawOverflow = true
			break
		}
	}
	if !sawOverflow {
		t.Fatal("expected slow client outbound buffer overflow")
	}

	code, ok := readCloseCodeFromRaw(slowConn, slowBr, 2*time.Second)
	if !ok || code != uint16(websocket.StatusTryAgainLater) {
		t.Fatalf("expected close code 1013 for slow client, got ok=%v code=%d", ok, code)
	}

	// Healthy client still receives messages.
	want := []byte(`{"type":"trip.event","status":"MATCHED"}`)
	if hasLive, allOK := hub.Send(goodUser, want); !hasLive || !allOK {
		t.Fatalf("expected healthy client enqueue ok, got hasLive=%v allOK=%v", hasLive, allOK)
	}
	rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, got, err := goodConn.Read(rctx)
	if err != nil || string(got) != string(want) {
		t.Fatalf("expected healthy client to receive %s, got %s (err=%v)", want, got, err)
	}
}

func TestHub_HeartbeatClosesClientAfterPongTimeout(t *testing.T) {
	logger := observability.NewLogger(io.Discard, 0, "ws-hb-test")
	hub := ws.NewHub(logger, ws.ClientConfig{
		SendBuffer:   4,
		PingInterval: 100 * time.Millisecond,
		PongTimeout:  200 * time.Millisecond,
	})
	user := ws.UserKey{Role: auth.RoleRider, ID: uuid.New()}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		hub.Serve(context.Background(), user, conn)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	rawConn, _ := rawWSUpgrade(t, addr, "/")
	defer rawConn.Close()

	// Wait until registered, then do NOT respond to pings.
	deadline := time.Now().Add(1 * time.Second)
	for hub.ConnectionCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	closeDeadline := time.Now().Add(2 * time.Second)
	for hub.ConnectionCount() > 0 && time.Now().Before(closeDeadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if hub.ConnectionCount() != 0 {
		t.Fatalf("expected unresponsive client to be closed after pong timeout, remaining=%d", hub.ConnectionCount())
	}
}
