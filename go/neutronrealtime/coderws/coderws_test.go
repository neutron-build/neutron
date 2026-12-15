package coderws_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/neutron-build/neutron/go/neutron"
	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/neutronrealtime/coderws"
)

// server runs h behind a real HTTP server. Closing the returned channel
// starts the "graceful drain" that neutron.ShutdownSignal reports.
func server(t *testing.T, h http.Handler) (wsURL string, draining chan struct{}) {
	t.Helper()
	draining = make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(neutron.ContextWithShutdownSignal(r.Context(), draining)))
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), draining
}

func dial(t *testing.T, url string, opts *websocket.DialOptions) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, url, opts)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	t.Cleanup(func() { c.CloseNow() })
	return c
}

func read(t *testing.T, c *websocket.Conn) (websocket.MessageType, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	typ, b, err := c.Read(ctx)
	return typ, string(b), err
}

func write(t *testing.T, c *websocket.Conn, msg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
		t.Fatalf("write %q: %v", msg, err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// Two real clients in one room: A's message reaches OnMessage, whose reply
// goes back to A alone, and B receives only what the server broadcasts.
func TestRoundTripRoutesInboundToOnMessage(t *testing.T) {
	hub := neutronrealtime.NewHub()
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{}),
		Hub:      hub,
		Room:     func(r *http.Request) (string, error) { return r.URL.Query().Get("room"), nil },
		OnMessage: func(r *http.Request, c *neutronrealtime.Conn, msg []byte) error {
			c.TrySend([]byte("ack:" + string(msg)))
			return nil
		},
	}))

	a := dial(t, url+"?room=lobby", nil)
	b := dial(t, url+"?room=lobby", nil)
	waitFor(t, "both clients in the room", func() bool { return hub.RoomCount("lobby") == 2 })

	write(t, a, "hello")
	if typ, m, err := read(t, a); err != nil || m != "ack:hello" || typ != websocket.MessageText {
		t.Fatalf("A read (%v, %q, %v), want a text ack:hello", typ, m, err)
	}
	hub.Broadcast("lobby", []byte("marker"))
	if _, m, err := read(t, b); err != nil || m != "marker" {
		t.Errorf("B read (%q, %v), want the marker: A's message must not be relayed to B", m, err)
	}
	if _, m, err := read(t, a); err != nil || m != "marker" {
		t.Errorf("A read (%q, %v), want the marker", m, err)
	}

	a.Close(websocket.StatusNormalClosure, "")
	b.Close(websocket.StatusNormalClosure, "")
	waitFor(t, "the hub to empty", func() bool { return hub.ConnectionCount() == 0 })
}

// The older relay constructors work over the adapter too.
func TestRoundTripLegacyRelay(t *testing.T) {
	hub := neutronrealtime.NewHub()
	url, _ := server(t, neutronrealtime.WebSocketHandlerWithRoom(hub, "r", coderws.Upgrader(coderws.Options{})))
	a := dial(t, url, nil)
	b := dial(t, url, nil)
	waitFor(t, "both clients in the room", func() bool { return hub.RoomCount("r") == 2 })
	write(t, a, "hi all")
	for name, c := range map[string]*websocket.Conn{"A": a, "B": b} {
		if _, m, err := read(t, c); err != nil || m != "hi all" {
			t.Errorf("%s read (%q, %v), want the relayed hi all", name, m, err)
		}
	}
}

func TestOnMessageErrorClosesWith1008(t *testing.T) {
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{}),
		OnMessage: func(*http.Request, *neutronrealtime.Conn, []byte) error {
			return neutron.ErrForbidden("not allowed in this room")
		},
	}))
	c := dial(t, url, nil)
	write(t, c, "do it")
	_, _, err := read(t, c)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.StatusPolicyViolation || ce.Reason != "not allowed in this room" {
		t.Errorf("read error = %v, want close 1008 with the AppError detail", err)
	}
}

// Over a real socket: a reply queued before OnMessage refuses the client
// arrives ahead of the 1008 close frame, and CloseWith closes from outside
// the handler with the chosen code after flushing SendControl.
func TestRoundTripReplyBeforeCloseAndCloseWith(t *testing.T) {
	conns := make(chan *neutronrealtime.Conn, 1)
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{}),
		OnConnect: func(_ *http.Request, c *neutronrealtime.Conn) error {
			conns <- c
			return nil
		},
		OnMessage: func(_ *http.Request, c *neutronrealtime.Conn, msg []byte) error {
			c.TrySend([]byte("refused:" + string(msg)))
			return neutron.ErrForbidden("session revoked")
		},
	}))

	for i := 0; i < 20; i++ {
		c := dial(t, url, nil)
		<-conns
		write(t, c, "cmd")
		if _, m, err := read(t, c); err != nil || m != "refused:cmd" {
			t.Fatalf("round %d: read (%q, %v), want the refusal before the close", i, m, err)
		}
		_, _, err := read(t, c)
		var ce websocket.CloseError
		if !errors.As(err, &ce) || ce.Code != websocket.StatusPolicyViolation {
			t.Fatalf("round %d: read error = %v, want close 1008", i, err)
		}
	}

	c := dial(t, url, nil)
	conn := <-conns
	if err := conn.SendControl(context.Background(), []byte("revoked")); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWith(4001, "session revoked"); err != nil {
		t.Fatal(err)
	}
	if _, m, err := read(t, c); err != nil || m != "revoked" {
		t.Fatalf("read (%q, %v), want the control message before the close", m, err)
	}
	_, _, err := read(t, c)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != 4001 || ce.Reason != "session revoked" {
		t.Errorf("read error = %v, want close 4001 with the reason", err)
	}
}

// The handler checks Origin before it calls the adapter, which has its own
// check turned off: a cross-origin upgrade must never reach Accept.
func TestCrossOriginRefusedBeforeTheAdapter(t *testing.T) {
	var accepted atomic.Int64
	up := coderws.Upgrader(coderws.Options{})
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: func(w http.ResponseWriter, r *http.Request) (neutronrealtime.WebSocketConn, error) {
			accepted.Add(1)
			return up(w, r)
		},
		TrustedOrigins: []string{"https://app.example.org"},
	}))
	withOrigin := func(o string) *websocket.DialOptions {
		return &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {o}}}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, url, withOrigin("https://evil.example"))
	if err == nil {
		t.Fatal("a cross-origin upgrade succeeded")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-origin response = %v, want 403", resp)
	} else if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
		t.Errorf("Content-Type = %q, want problem+json", ct)
	}
	if n := accepted.Load(); n != 0 {
		t.Fatalf("the adapter was called %d times for a cross-origin upgrade", n)
	}

	dial(t, url, withOrigin("https://app.example.org"))
	dial(t, url, withOrigin("http://"+strings.TrimPrefix(url, "ws://"))) // same host
	dial(t, url, nil)                                                    // non-browser client
	if n := accepted.Load(); n != 3 {
		t.Errorf("adapter called %d times, want 3 (trusted, same host, no Origin)", n)
	}
}

// When the server starts its graceful drain, clients get close 1001 within
// a second and the handler unregisters them.
func TestShutdownClosesWith1001(t *testing.T) {
	hub := neutronrealtime.NewHub()
	url, draining := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{}),
		Hub:      hub,
	}))
	c := dial(t, url, nil)
	waitFor(t, "the connection to register", func() bool { return hub.ConnectionCount() == 1 })

	errc := make(chan error, 1)
	go func() {
		_, _, err := c.Read(context.Background())
		errc <- err
	}()
	start := time.Now()
	close(draining)
	select {
	case err := <-errc:
		if code := websocket.CloseStatus(err); code != websocket.StatusGoingAway {
			t.Errorf("close status = %v (%v), want 1001", code, err)
		}
	case <-time.After(time.Second):
		t.Fatal("no close frame within 1s of the drain starting")
	}
	t.Logf("closed %v after the drain started", time.Since(start))
	waitFor(t, "the hub to empty", func() bool { return hub.ConnectionCount() == 0 })
}

func TestReadLimitClosesWith1009(t *testing.T) {
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{ReadLimit: 16}),
	}))
	c := dial(t, url, nil)
	write(t, c, strings.Repeat("x", 32))
	_, _, err := read(t, c)
	if code := websocket.CloseStatus(err); code != websocket.StatusMessageTooBig {
		t.Errorf("close status = %v (%v), want 1009", code, err)
	}
}

func TestOptions(t *testing.T) {
	var pings atomic.Int64
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{
			Subprotocols: []string{"chat.v2"},
			MessageType:  websocket.MessageBinary,
		}),
		PingInterval: 5 * time.Millisecond,
		OnConnect: func(_ *http.Request, c *neutronrealtime.Conn) error {
			c.TrySend([]byte{0xff, 0x00})
			return nil
		},
	}))
	c := dial(t, url, &websocket.DialOptions{
		Subprotocols: []string{"chat.v2"},
		OnPingReceived: func(context.Context, []byte) bool {
			pings.Add(1)
			return true
		},
	})
	if got := c.Subprotocol(); got != "chat.v2" {
		t.Errorf("Subprotocol() = %q, want chat.v2", got)
	}
	typ, m, err := read(t, c)
	if err != nil || typ != websocket.MessageBinary || m != "\xff\x00" {
		t.Errorf("read (%v, %q, %v), want a binary message", typ, m, err)
	}
	// Pings are answered by the client's reader.
	go c.Read(context.Background())
	waitFor(t, "server pings", func() bool { return pings.Load() >= 2 })
}

// Connections that come and go over a real socket leave no goroutines
// behind on the server.
func TestNoGoroutineLeak(t *testing.T) {
	hub := neutronrealtime.NewHub()
	url, _ := server(t, neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader:     coderws.Upgrader(coderws.Options{}),
		Hub:          hub,
		PingInterval: time.Millisecond,
		OnMessage: func(_ *http.Request, c *neutronrealtime.Conn, msg []byte) error {
			c.TrySend(msg)
			return nil
		},
	}))
	// Warm up the client transport so its goroutines are in the baseline.
	c := dial(t, url, nil)
	c.Close(websocket.StatusNormalClosure, "")
	waitFor(t, "the hub to empty", func() bool { return hub.ConnectionCount() == 0 })
	before := runtime.NumGoroutine()

	for i := 0; i < 20; i++ {
		c := dial(t, url, nil)
		write(t, c, "ping")
		if _, m, err := read(t, c); err != nil || m != "ping" {
			t.Fatalf("echo = (%q, %v)", m, err)
		}
		c.Close(websocket.StatusNormalClosure, "")
	}
	waitFor(t, "the hub to empty", func() bool { return hub.ConnectionCount() == 0 })
	waitFor(t, "goroutines to return to the baseline", func() bool { return runtime.NumGoroutine() <= before })
}
