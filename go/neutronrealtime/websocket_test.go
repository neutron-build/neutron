package neutronrealtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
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
