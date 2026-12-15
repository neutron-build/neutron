package neutronrealtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// problemJSON is the wire shape FRAMEWORK_CONTRACT.md §2 requires of every
// error, asserted field by field so a renamed key fails here rather than
// downstream.
type problemJSON struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

// assertProblem checks one response against the contract: status, the
// problem+json media type, and all four required fields mapped to the
// standard titles.
func assertProblem(t *testing.T, w *httptest.ResponseRecorder, status int, typeSuffix, title string) problemJSON {
	t.Helper()
	if w.Code != status {
		t.Errorf("status = %d, want %d", w.Code, status)
	}
	ct := w.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "application/problem+json") {
		t.Errorf("Content-Type = %q, want application/problem+json", ct)
	}
	var p problemJSON
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatalf("body is not problem+json: %v (%q)", err, w.Body.String())
	}
	if p.Type != "https://neutron.dev/errors/"+typeSuffix {
		t.Errorf("type = %q, want .../%s", p.Type, typeSuffix)
	}
	if p.Title != title {
		t.Errorf("title = %q, want %q", p.Title, title)
	}
	if p.Status != status {
		t.Errorf("status field = %d, want %d", p.Status, status)
	}
	if p.Detail == "" {
		t.Error("detail is empty; the contract requires it")
	}
	return p
}

// countHeaderWrites wraps a recorder to count WriteHeader calls. The real
// server logs "superfluous response.WriteHeader call" for the second one and
// appends the body to the already-sent response; the recorder alone hides
// the double write because it drops repeated WriteHeader calls.
type countHeaderWrites struct {
	*httptest.ResponseRecorder
	headers int
}

func (c *countHeaderWrites) WriteHeader(code int) {
	c.headers++
	c.ResponseRecorder.WriteHeader(code)
}

// gorillaStyleUpgrader mimics what gorilla/websocket's Upgrader.Upgrade does
// on handshake failure (and nhooyr.io/websocket's Accept likewise): it writes
// an HTTP error response and THEN returns the error.
func gorillaStyleUpgrader(w http.ResponseWriter, _ *http.Request) (WebSocketConn, error) {
	w.Header().Set("Sec-Websocket-Version", "13")
	http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
	return nil, errors.New("websocket: the client is not using the websocket protocol")
}

// silentUpgrader returns an error without touching the ResponseWriter.
func silentUpgrader(_ http.ResponseWriter, _ *http.Request) (WebSocketConn, error) {
	return nil, errors.New("boom")
}

func crossOriginWSRequest() *http.Request {
	r := httptest.NewRequest("GET", "http://example.com/ws", nil)
	r.Header.Set("Origin", "http://evil.example")
	return r
}

func TestWebSocketOriginRejectedAsProblem(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    http.Handler
	}{
		{"WebSocketHandler", WebSocketHandler(NewHub(), nil)},
		{"WebSocketHandlerWithRoom", WebSocketHandlerWithRoom(NewHub(), "r", nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.h.ServeHTTP(w, crossOriginWSRequest())
			assertProblem(t, w, http.StatusForbidden, "forbidden", "Forbidden")
		})
	}
}

func TestWebSocketUpgradeFailureUpgraderOwnsTheResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    http.Handler
	}{
		{"WebSocketHandler", WebSocketHandler(NewHub(), gorillaStyleUpgrader)},
		{"WebSocketHandlerWithRoom", WebSocketHandlerWithRoom(NewHub(), "r", gorillaStyleUpgrader)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &countHeaderWrites{ResponseRecorder: httptest.NewRecorder()}
			tc.h.ServeHTTP(w, httptest.NewRequest("GET", "/ws", nil))

			if w.headers != 1 {
				t.Errorf("WriteHeader called %d times for one failed upgrade, want 1 — the upgrader already wrote the failure response", w.headers)
			}
			if body := w.Body.String(); strings.Contains(body, "WebSocket upgrade failed") {
				t.Errorf("handler wrote a second body over the upgrader's response; body = %q", body)
			}
			if body := w.Body.String(); !strings.Contains(body, http.StatusText(http.StatusBadRequest)) {
				t.Errorf("upgrader's own response must survive intact; body = %q", body)
			}
		})
	}
}

func TestWebSocketUpgradeFailureWithoutResponseIsProblem(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    http.Handler
	}{
		{"WebSocketHandler", WebSocketHandler(NewHub(), silentUpgrader)},
		{"WebSocketHandlerWithRoom", WebSocketHandlerWithRoom(NewHub(), "r", silentUpgrader)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.h.ServeHTTP(w, httptest.NewRequest("GET", "/ws", nil))
			assertProblem(t, w, http.StatusBadRequest, "bad-request", "Bad Request")
		})
	}
}

func TestGenerateConnID(t *testing.T) {
	id1 := generateConnID()
	id2 := generateConnID()
	if id1 == "" {
		t.Error("empty conn ID")
	}
	if id1 == id2 {
		t.Error("conn IDs should be unique")
	}
	if len(id1) != 32 { // 16 bytes hex-encoded
		t.Errorf("conn ID length = %d, want 32", len(id1))
	}
}

func TestWebSocketHandlerNotNil(t *testing.T) {
	hub := NewHub()
	// Just verify it returns a non-nil handler
	handler := WebSocketHandler(hub, nil)
	if handler == nil {
		t.Error("handler should not be nil")
	}
}

func TestWebSocketHandlerWithRoomNotNil(t *testing.T) {
	hub := NewHub()
	handler := WebSocketHandlerWithRoom(hub, "test-room", nil)
	if handler == nil {
		t.Error("handler should not be nil")
	}
}

// fakeWS is a WebSocketConn driven by the test. ReadMessage blocks until the
// client "disconnects" (closeRead) and then returns io.EOF, as the real
// libraries do. With stallWrites, WriteMessage blocks until its context ends,
// like a write to a client that has stopped reading.
type fakeWS struct {
	clientGone  chan struct{}
	stallWrites bool
	writing     chan struct{} // closed when a stalled write has started

	mu          sync.Mutex
	writeBounds []bool // per write: did its context carry a deadline?
	closed      bool
	once        sync.Once
	writeOnce   sync.Once
}

func newFakeWS(stallWrites bool) *fakeWS {
	return &fakeWS{clientGone: make(chan struct{}), stallWrites: stallWrites, writing: make(chan struct{})}
}

func (f *fakeWS) closeRead() { f.once.Do(func() { close(f.clientGone) }) }

func (f *fakeWS) ReadMessage(ctx context.Context) ([]byte, error) {
	select {
	case <-f.clientGone:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeWS) WriteMessage(ctx context.Context, _ []byte) error {
	_, bounded := ctx.Deadline()
	f.mu.Lock()
	f.writeBounds = append(f.writeBounds, bounded)
	f.mu.Unlock()
	if !f.stallWrites {
		return nil
	}
	f.writeOnce.Do(func() { close(f.writing) })
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeWS) Close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

func (f *fakeWS) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// wsConstructors lists every WebSocket handler constructor, so the leak tests
// cover each of them.
var wsConstructors = []struct {
	name  string
	build func(*Hub, Upgrader) http.Handler
}{
	{"WebSocketHandler", WebSocketHandler},
	{"WebSocketHandlerWithRoom", func(h *Hub, up Upgrader) http.Handler { return WebSocketHandlerWithRoom(h, "room", up) }},
	{"NewWebSocketHandler", func(h *Hub, up Upgrader) http.Handler {
		return NewWebSocketHandler(WebSocketOptions{
			Upgrader:  up,
			Hub:       h,
			Room:      func(*http.Request) (string, error) { return "room", nil },
			OnMessage: func(*http.Request, *Conn, []byte) error { return nil },
		})
	}},
}

func upgradeTo(ws WebSocketConn) Upgrader {
	return func(http.ResponseWriter, *http.Request) (WebSocketConn, error) { return ws, nil }
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// serveUntilClientCloses runs the handler, has the client disconnect once the
// connection is registered (after an optional step), and requires the handler
// to return within 1s with the hub and the socket cleaned up.
func serveUntilClientCloses(t *testing.T, ws *fakeWS, hub *Hub, h http.Handler, whileOpen func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/ws", nil))
	}()
	waitFor(t, "the connection to register", func() bool { return hub.ConnectionCount() == 1 })
	if whileOpen != nil {
		whileOpen()
	}
	ws.closeRead()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("handler still running 1s after the client closed (connections=%d, room members=%d)",
			hub.ConnectionCount(), hub.RoomCount("room"))
	}
	if n := hub.ConnectionCount(); n != 0 {
		t.Errorf("ConnectionCount() = %d after return, want 0", n)
	}
	if n := hub.RoomCount("room"); n != 0 {
		t.Errorf("RoomCount() = %d after return, want 0", n)
	}
	if !ws.isClosed() {
		t.Error("socket was not closed")
	}
}

// A client that disconnects from a quiet hub ends the handler. The writer
// goroutine used to range over conn.Send, which only Unregister closes, and
// Unregister was deferred until after the writer finished: with no later
// broadcast to make a write fail, the goroutine, the socket and the hub entry
// leaked for the life of the process.
func TestWebSocketHandlerReturnsWhenClientCloses(t *testing.T) {
	for _, tc := range wsConstructors {
		t.Run(tc.name, func(t *testing.T) {
			ws, hub := newFakeWS(false), NewHub()
			serveUntilClientCloses(t, ws, hub, tc.build(hub, upgradeTo(ws)), nil)
		})
	}
}

// A write to a client that has stopped reading is bounded by a deadline, and
// is abandoned when the client's read side closes, so a stalled peer cannot
// pin the writer goroutine.
func TestWebSocketHandlerReturnsWhenWriteStalls(t *testing.T) {
	for _, tc := range wsConstructors {
		t.Run(tc.name, func(t *testing.T) {
			ws, hub := newFakeWS(true), NewHub()
			serveUntilClientCloses(t, ws, hub, tc.build(hub, upgradeTo(ws)), func() {
				hub.BroadcastAll([]byte("hello"))
				select {
				case <-ws.writing:
				case <-time.After(time.Second):
					t.Fatal("writer never picked up the broadcast")
				}
			})
			ws.mu.Lock()
			defer ws.mu.Unlock()
			for i, bounded := range ws.writeBounds {
				if !bounded {
					t.Errorf("write %d had no deadline", i)
				}
			}
		})
	}
}

// TrySend queues without blocking, reports a full buffer as a counted drop,
// and reports a closed connection as false instead of panicking.
func TestConnTrySend(t *testing.T) {
	hub := NewHub()
	c := NewConn("c1", 1)
	hub.Register(c)

	if !c.TrySend([]byte("a")) {
		t.Fatal("TrySend into an empty buffer = false, want true")
	}
	if c.TrySend([]byte("b")) {
		t.Fatal("TrySend into a full buffer = true, want false")
	}
	if got := c.Dropped(); got != 1 {
		t.Errorf("Dropped() = %d after one overflow, want 1", got)
	}
	if got := string(<-c.Send); got != "a" {
		t.Errorf("queued message = %q, want %q", got, "a")
	}

	hub.Unregister(c)
	if c.TrySend([]byte("c")) {
		t.Error("TrySend after Unregister = true, want false")
	}
	if got := c.Dropped(); got != 1 {
		t.Errorf("Dropped() = %d after a send to a closed conn, want 1 (not counted)", got)
	}
}

// clientWS is a scripted client for NewWebSocketHandler tests. The test
// sends client messages with say and reads what the server wrote from out.
// CloseWithStatus behaves like a peer that answers the close frame at once:
// the server's pending read ends.
type clientWS struct {
	in    chan []byte
	out   chan []byte
	gone  chan struct{}
	once  sync.Once
	stall bool // WriteMessage blocks until its context ends

	mu        sync.Mutex
	closeCode int
	closeWhy  string
}

func newClientWS() *clientWS {
	return &clientWS{in: make(chan []byte), out: make(chan []byte, 64), gone: make(chan struct{})}
}

func (c *clientWS) say(t *testing.T, msg string) {
	t.Helper()
	select {
	case c.in <- []byte(msg):
	case <-time.After(time.Second):
		t.Fatalf("server did not read %q", msg)
	}
}

func (c *clientWS) disconnect() { c.once.Do(func() { close(c.gone) }) }

func (c *clientWS) ReadMessage(ctx context.Context) ([]byte, error) {
	select {
	case m := <-c.in:
		return m, nil
	case <-c.gone:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *clientWS) WriteMessage(ctx context.Context, msg []byte) error {
	if c.stall {
		<-ctx.Done()
		return ctx.Err()
	}
	select {
	case c.out <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *clientWS) Close() error {
	c.disconnect()
	return nil
}

// next returns the next message the server wrote, failing after 1s.
func (c *clientWS) next(t *testing.T) string {
	t.Helper()
	select {
	case m := <-c.out:
		return string(m)
	case <-time.After(time.Second):
		t.Fatal("no message from the server within 1s")
		return ""
	}
}

// statusClientWS also implements StatusCloser.
type statusClientWS struct{ *clientWS }

func (c statusClientWS) CloseWithStatus(code int, reason string) error {
	c.mu.Lock()
	if c.closeCode == 0 {
		c.closeCode, c.closeWhy = code, reason
	}
	c.mu.Unlock()
	c.disconnect()
	return nil
}

func (c *clientWS) closeStatus() (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeCode, c.closeWhy
}

// pingClientWS also implements Pinger; fail makes every ping fail.
type pingClientWS struct {
	*clientWS
	pings atomic.Int64
	fail  bool
}

func (c *pingClientWS) Ping(ctx context.Context) error {
	c.pings.Add(1)
	if c.fail {
		return errors.New("no pong")
	}
	return nil
}

// serve runs h for req on its own goroutine; the returned channel closes
// when ServeHTTP returns.
func serve(h http.Handler, req *http.Request) (*httptest.ResponseRecorder, <-chan struct{}) {
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, req)
	}()
	return w, done
}

func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("handler still running 1s after %s", what)
	}
}

// Inbound messages reach OnMessage with the sender's Conn and the upgrade
// request, and are not delivered to other clients, the sender included.
func TestNewWebSocketHandlerRoutesInboundToOnMessage(t *testing.T) {
	hub := NewHub()
	type inbound struct {
		connID, msg, user string
	}
	got := make(chan inbound, 4)
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader: ctxUpgrader,
		Hub:      hub,
		Room:     func(*http.Request) (string, error) { return "lobby", nil },
		OnMessage: func(r *http.Request, c *Conn, msg []byte) error {
			got <- inbound{c.ID, string(msg), r.Header.Get("X-User")}
			return nil
		},
	})

	a, b := newClientWS(), newClientWS()
	_, doneA := serve(h, testWSRequest(a, "alice"))
	_, doneB := serve(h, testWSRequest(b, "bob"))
	waitFor(t, "both clients to join", func() bool { return hub.RoomCount("lobby") == 2 })

	a.say(t, "hello")
	select {
	case in := <-got:
		if in.msg != "hello" || in.user != "alice" || in.connID == "" {
			t.Errorf("OnMessage got %+v, want alice's hello", in)
		}
	case <-time.After(time.Second):
		t.Fatal("OnMessage was not called")
	}

	hub.Broadcast("lobby", []byte("marker"))
	if m := b.next(t); m != "marker" {
		t.Errorf("bob's first message = %q, want the marker: the inbound message was relayed", m)
	}
	if m := a.next(t); m != "marker" {
		t.Errorf("alice's first message = %q, want the marker: the inbound message was echoed", m)
	}

	a.disconnect()
	b.disconnect()
	waitDone(t, doneA, "alice left")
	waitDone(t, doneB, "bob left")
}

type ctxKeyTestWS struct{}

// testWSRequest is an upgrade request whose Upgrader returns ws.
func testWSRequest(ws WebSocketConn, user string) *http.Request {
	r := httptest.NewRequest("GET", "http://example.com/ws", nil)
	r.Header.Set("X-User", user)
	return r.WithContext(context.WithValue(r.Context(), ctxKeyTestWS{}, ws))
}

func ctxUpgrader(w http.ResponseWriter, r *http.Request) (WebSocketConn, error) {
	return r.Context().Value(ctxKeyTestWS{}).(WebSocketConn), nil
}

// Room is chosen per request; an AppError from Room refuses the request
// before the upgrade, and an empty room joins none.
func TestNewWebSocketHandlerRoomPerRequest(t *testing.T) {
	hub := NewHub()
	var upgrades atomic.Int64
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader: func(w http.ResponseWriter, r *http.Request) (WebSocketConn, error) {
			upgrades.Add(1)
			return ctxUpgrader(w, r)
		},
		Hub: hub,
		Room: func(r *http.Request) (string, error) {
			room := r.URL.Query().Get("room")
			if room == "secret" {
				return "", neutron.ErrForbidden("not a member of this room")
			}
			return room, nil
		},
	})
	withRoom := func(ws WebSocketConn, room string) *http.Request {
		r := testWSRequest(ws, "u")
		r.URL.RawQuery = "room=" + room
		return r
	}

	x, y, none := newClientWS(), newClientWS(), newClientWS()
	_, doneX := serve(h, withRoom(x, "x"))
	_, doneY := serve(h, withRoom(y, "y"))
	_, doneNone := serve(h, withRoom(none, ""))
	waitFor(t, "three connections", func() bool { return hub.ConnectionCount() == 3 })
	waitFor(t, "rooms x and y", func() bool { return hub.RoomCount("x") == 1 && hub.RoomCount("y") == 1 })
	if n := hub.RoomCount(""); n != 0 {
		t.Errorf("an empty room joined %d connections, want 0", n)
	}

	hub.Broadcast("x", []byte("to-x"))
	hub.BroadcastAll([]byte("to-all"))
	if m := x.next(t); m != "to-x" {
		t.Errorf("room x got %q first, want to-x", m)
	}
	if m := y.next(t); m != "to-all" {
		t.Errorf("room y got %q first, want to-all (not room x's message)", m)
	}

	before := upgrades.Load()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, withRoom(newClientWS(), "secret"))
	assertProblem(t, w, http.StatusForbidden, "forbidden", "Forbidden")
	if upgrades.Load() != before {
		t.Error("a request refused by Room was upgraded")
	}

	for _, c := range []*clientWS{x, y, none} {
		c.disconnect()
	}
	for _, d := range []<-chan struct{}{doneX, doneY, doneNone} {
		waitDone(t, d, "the client left")
	}
}

// The Origin check runs before the Upgrader: neutron.CrossOrigin passes GET,
// so this is the only cross-site defence an upgrade has.
func TestNewWebSocketHandlerOriginCheck(t *testing.T) {
	cases := []struct {
		origin string
		ok     bool
	}{
		{"", true}, // non-browser client
		{"http://example.com", true},
		{"https://EXAMPLE.com", true}, // hosts compare case-insensitively
		{"https://app.example.org", true},
		{"HTTPS://App.Example.Org", true},
		{"http://app.example.org", false}, // trusted origin is https only
		{"http://evil.example", false},
		{"http://example.com.evil.example", false},
		{"null", false},
		{"::not a url", false},
	}
	for _, tc := range cases {
		t.Run(tc.origin, func(t *testing.T) {
			var upgraded atomic.Bool
			h := NewWebSocketHandler(WebSocketOptions{
				Upgrader: func(http.ResponseWriter, *http.Request) (WebSocketConn, error) {
					upgraded.Store(true)
					return nil, errors.New("stop here")
				},
				TrustedOrigins: []string{"https://app.example.org"},
			})
			r := httptest.NewRequest("GET", "http://example.com/ws", nil)
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if upgraded.Load() != tc.ok {
				t.Errorf("Upgrader called = %v, want %v", upgraded.Load(), tc.ok)
			}
			if !tc.ok {
				assertProblem(t, w, http.StatusForbidden, "forbidden", "Forbidden")
			}
		})
	}
}

func TestNewWebSocketHandlerConstructionPanics(t *testing.T) {
	up := func(http.ResponseWriter, *http.Request) (WebSocketConn, error) { return nil, nil }
	room := func(*http.Request) (string, error) { return "r", nil }
	for name, opts := range map[string]WebSocketOptions{
		"nil Upgrader":          {},
		"Room without Hub":      {Upgrader: up, Room: room},
		"negative SendBuffer":   {Upgrader: up, SendBuffer: -1},
		"negative WriteTimeout": {Upgrader: up, WriteTimeout: -time.Second},
		"origin without scheme": {Upgrader: up, TrustedOrigins: []string{"app.example.org"}},
		"origin with path":      {Upgrader: up, TrustedOrigins: []string{"https://app.example.org/x"}},
		"origin with query":     {Upgrader: up, TrustedOrigins: []string{"https://app.example.org?x"}},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("NewWebSocketHandler did not panic")
				}
			}()
			NewWebSocketHandler(opts)
		})
	}
}

// On graceful shutdown the connection closes with 1001, promptly, and the
// handler returns; a connection without StatusCloser is closed plainly.
func TestNewWebSocketHandlerClosesGoingAwayOnShutdown(t *testing.T) {
	for _, withStatus := range []bool{true, false} {
		name := "StatusCloser"
		if !withStatus {
			name = "plain"
		}
		t.Run(name, func(t *testing.T) {
			c := newClientWS()
			var ws WebSocketConn = c
			if withStatus {
				ws = statusClientWS{c}
			}
			hub := NewHub()
			var closed atomic.Bool
			h := NewWebSocketHandler(WebSocketOptions{
				Upgrader: ctxUpgrader,
				Hub:      hub,
				OnClose:  func(*http.Request, *Conn) { closed.Store(true) },
			})
			draining := make(chan struct{})
			r := testWSRequest(ws, "u")
			r = r.WithContext(neutron.ContextWithShutdownSignal(r.Context(), draining))
			_, done := serve(h, r)
			waitFor(t, "the connection to register", func() bool { return hub.ConnectionCount() == 1 })

			close(draining)
			waitDone(t, done, "the drain started")
			if withStatus {
				if code, why := c.closeStatus(); code != CloseGoingAway || why == "" {
					t.Errorf("closed with (%d, %q), want (%d, a reason)", code, why, CloseGoingAway)
				}
			}
			if hub.ConnectionCount() != 0 {
				t.Error("connection still registered after shutdown")
			}
			if !closed.Load() {
				t.Error("OnClose not called on shutdown")
			}
		})
	}
}

// An OnMessage error closes with 1008. An AppError's detail is the reason;
// another error's text is not sent to the client.
func TestNewWebSocketHandlerOnMessageErrorClosesPolicyViolation(t *testing.T) {
	for _, tc := range []struct {
		err    error
		reason string
	}{
		{neutron.ErrForbidden("session expired"), "session expired"},
		{errors.New("db password is hunter2"), "message rejected"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			c := newClientWS()
			hub := NewHub()
			h := NewWebSocketHandler(WebSocketOptions{
				Upgrader:  ctxUpgrader,
				Hub:       hub,
				OnMessage: func(*http.Request, *Conn, []byte) error { return tc.err },
			})
			_, done := serve(h, testWSRequest(statusClientWS{c}, "u"))
			c.say(t, "do something")
			waitDone(t, done, "OnMessage failed")
			if code, why := c.closeStatus(); code != ClosePolicyViolation || why != tc.reason {
				t.Errorf("closed with (%d, %q), want (%d, %q)", code, why, ClosePolicyViolation, tc.reason)
			}
			if hub.ConnectionCount() != 0 {
				t.Error("connection still registered")
			}
		})
	}
}

// An OnConnect error closes with 1008 before the connection joins its room;
// OnClose is not called for it.
func TestNewWebSocketHandlerOnConnectRejects(t *testing.T) {
	c := newClientWS()
	hub := NewHub()
	var onClose atomic.Bool
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader:  ctxUpgrader,
		Hub:       hub,
		Room:      func(*http.Request) (string, error) { return "r", nil },
		OnConnect: func(*http.Request, *Conn) error { return neutron.ErrUnauthorized("log in first") },
		OnClose:   func(*http.Request, *Conn) { onClose.Store(true) },
	})
	_, done := serve(h, testWSRequest(statusClientWS{c}, "u"))
	waitDone(t, done, "OnConnect refused")
	if code, why := c.closeStatus(); code != ClosePolicyViolation || why != "log in first" {
		t.Errorf("closed with (%d, %q), want (%d, %q)", code, why, ClosePolicyViolation, "log in first")
	}
	if hub.ConnectionCount() != 0 || hub.RoomCount("r") != 0 {
		t.Error("a rejected connection stayed registered")
	}
	if onClose.Load() {
		t.Error("OnClose called for a connection OnConnect refused")
	}
}

// A client that stops reading fills its SendBuffer; TrySend then reports
// false and counts the drop instead of blocking the caller, and the
// connection still ends cleanly. After it ends TrySend reports false.
func TestNewWebSocketHandlerSlowConsumer(t *testing.T) {
	c := newClientWS()
	c.stall = true
	conns := make(chan *Conn, 1)
	var afterClose atomic.Bool
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader:     ctxUpgrader,
		SendBuffer:   2,
		WriteTimeout: time.Minute, // the stall ends by disconnect, not by deadline
		OnConnect:    func(_ *http.Request, conn *Conn) error { conns <- conn; return nil },
		OnClose: func(_ *http.Request, conn *Conn) {
			afterClose.Store(!conn.TrySend([]byte("late")))
		},
	})
	_, done := serve(h, testWSRequest(c, "u"))
	conn := <-conns

	start := time.Now()
	sent := 0
	for i := 0; i < 10; i++ {
		if conn.TrySend([]byte("x")) {
			sent++
		}
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Errorf("TrySend blocked on a slow client for %v", time.Since(start))
	}
	// One message may be in the stalled write, two in the buffer.
	if sent < 2 || sent > 3 {
		t.Errorf("TrySend accepted %d of 10 with SendBuffer 2, want 2 or 3", sent)
	}
	if got := conn.Dropped(); got != uint64(10-sent) {
		t.Errorf("Dropped() = %d, want %d", got, 10-sent)
	}

	c.disconnect()
	waitDone(t, done, "the slow client left")
	if !afterClose.Load() {
		t.Error("TrySend in OnClose reported true for a closed connection")
	}
}

// The writer pings a Pinger every PingInterval, a failed ping ends the
// connection, and a negative PingInterval disables pings.
func TestNewWebSocketHandlerPings(t *testing.T) {
	t.Run("pings", func(t *testing.T) {
		p := &pingClientWS{clientWS: newClientWS()}
		h := NewWebSocketHandler(WebSocketOptions{Upgrader: ctxUpgrader, PingInterval: 2 * time.Millisecond})
		_, done := serve(h, testWSRequest(p, "u"))
		waitFor(t, "three pings", func() bool { return p.pings.Load() >= 3 })
		p.disconnect()
		waitDone(t, done, "the client left")
	})
	t.Run("failed ping closes", func(t *testing.T) {
		p := &pingClientWS{clientWS: newClientWS(), fail: true}
		h := NewWebSocketHandler(WebSocketOptions{Upgrader: ctxUpgrader, PingInterval: 2 * time.Millisecond})
		_, done := serve(h, testWSRequest(p, "u"))
		waitDone(t, done, "a ping failed")
	})
	t.Run("disabled", func(t *testing.T) {
		p := &pingClientWS{clientWS: newClientWS()}
		h := NewWebSocketHandler(WebSocketOptions{Upgrader: ctxUpgrader, PingInterval: -1})
		_, done := serve(h, testWSRequest(p, "u"))
		time.Sleep(20 * time.Millisecond)
		p.disconnect()
		waitDone(t, done, "the client left")
		if n := p.pings.Load(); n != 0 {
			t.Errorf("%d pings with PingInterval < 0, want 0", n)
		}
	})
}

// A connection behind neutron.Timeout outlives it: the handler stops the
// timer, so its read context is not cancelled.
func TestNewWebSocketHandlerOutlivesTimeoutMiddleware(t *testing.T) {
	c := newClientWS()
	hub := NewHub()
	h := neutron.Timeout(20 * time.Millisecond)(NewWebSocketHandler(WebSocketOptions{Upgrader: ctxUpgrader, Hub: hub}))
	_, done := serve(h, testWSRequest(c, "u"))
	waitFor(t, "the connection to register", func() bool { return hub.ConnectionCount() == 1 })
	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("the connection ended at the Timeout middleware's deadline")
	default:
	}
	hub.BroadcastAll([]byte("still here"))
	if m := c.next(t); m != "still here" {
		t.Errorf("got %q, want still here", m)
	}
	c.disconnect()
	waitDone(t, done, "the client left")
}

// Many connections that come and go leave no goroutines behind: not the
// writer, not the ping ticker, not the handler.
func TestNewWebSocketHandlerNoGoroutineLeak(t *testing.T) {
	hub := NewHub()
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader:     ctxUpgrader,
		Hub:          hub,
		Room:         func(*http.Request) (string, error) { return "r", nil },
		PingInterval: time.Millisecond,
		OnMessage:    func(*http.Request, *Conn, []byte) error { return nil },
	})
	before := runtime.NumGoroutine()
	for i := 0; i < 50; i++ {
		p := &pingClientWS{clientWS: newClientWS()}
		_, done := serve(h, testWSRequest(p, "u"))
		p.say(t, "hi")
		hub.Broadcast("r", []byte("x"))
		p.disconnect()
		waitDone(t, done, "the client left")
	}
	waitFor(t, "goroutines to return to the baseline", func() bool { return runtime.NumGoroutine() <= before })
	if n := hub.ConnectionCount(); n != 0 {
		t.Errorf("ConnectionCount() = %d, want 0", n)
	}
}

func TestTruncateReason(t *testing.T) {
	long := strings.Repeat("é", 100) // 200 bytes
	got := truncateReason(long)
	if len(got) > maxCloseReason {
		t.Errorf("len = %d, want <= %d", len(got), maxCloseReason)
	}
	if !strings.HasPrefix(long, got) || len(got) != 122 {
		t.Errorf("truncated to %d bytes, want 122 (a whole rune boundary)", len(got))
	}
	if truncateReason("short") != "short" {
		t.Error("a short reason changed")
	}
}

// The core package must not link coder/websocket: only importers of the
// coderws adapter pay for it.
func TestCorePackageDoesNotImportWebSocketLibrary(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not on PATH")
	}
	out, err := exec.Command(goTool, "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps: %v\n%s", err, out)
	}
	for _, dep := range strings.Fields(string(out)) {
		if strings.HasPrefix(dep, "github.com/coder/websocket") || strings.HasSuffix(dep, "/neutronrealtime/coderws") {
			t.Errorf("neutronrealtime depends on %s; WebSocket libraries belong in adapter packages", dep)
		}
	}
}

// blockingReadWS is an adapter whose ReadMessage ignores its context and
// returns only once Close is called, as gorilla/websocket's ReadMessage
// does. Every write and ping fails, like a peer that has gone away.
type blockingReadWS struct {
	closed chan struct{}
	once   sync.Once
}

func newBlockingReadWS() *blockingReadWS { return &blockingReadWS{closed: make(chan struct{})} }

func (b *blockingReadWS) ReadMessage(context.Context) ([]byte, error) {
	<-b.closed
	return nil, io.EOF
}

func (b *blockingReadWS) WriteMessage(context.Context, []byte) error {
	return errors.New("write timeout: peer gone")
}

func (b *blockingReadWS) Ping(context.Context) error { return errors.New("no pong") }

func (b *blockingReadWS) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

// When the writer stops (a failed write, a failed ping, or the request's
// context ending), it must close the socket: an adapter whose ReadMessage
// ignores ctx is otherwise blocked for good, leaking the handler goroutine,
// the socket and the hub entry.
func TestWebSocketWriterExitClosesSocketForCtxIgnoringReader(t *testing.T) {
	cases := []struct {
		name    string
		trigger func(hub *Hub, cancel context.CancelFunc)
		opts    func(*WebSocketOptions)
	}{
		{"write error", func(hub *Hub, _ context.CancelFunc) { hub.BroadcastAll([]byte("hi")) }, nil},
		{"ping error", func(*Hub, context.CancelFunc) {}, func(o *WebSocketOptions) { o.PingInterval = 5 * time.Millisecond }},
		{"request context done", func(_ *Hub, cancel context.CancelFunc) { cancel() }, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub, ws := NewHub(), newBlockingReadWS()
			opts := WebSocketOptions{Upgrader: upgradeTo(ws), Hub: hub}
			if tc.opts != nil {
				tc.opts(&opts)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, done := serve(NewWebSocketHandler(opts), httptest.NewRequest("GET", "/ws", nil).WithContext(ctx))
			waitFor(t, "the connection to register", func() bool { return hub.ConnectionCount() == 1 })
			tc.trigger(hub, cancel)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatalf("handler still running 2s after the writer stopped (connections=%d)", hub.ConnectionCount())
			}
			if n := hub.ConnectionCount(); n != 0 {
				t.Errorf("ConnectionCount() = %d after return, want 0", n)
			}
		})
	}
}
