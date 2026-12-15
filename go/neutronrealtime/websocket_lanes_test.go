package neutronrealtime

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// gatedWS is a status-closing client whose first write blocks until gate is
// closed, so the test can queue messages behind a busy writer.
type gatedWS struct {
	statusClientWS
	gate    chan struct{}
	writing chan struct{} // closed when the first write has started
	first   sync.Once
}

func newGatedWS() *gatedWS {
	return &gatedWS{
		statusClientWS: statusClientWS{newClientWS()},
		gate:           make(chan struct{}),
		writing:        make(chan struct{}),
	}
}

func (g *gatedWS) WriteMessage(ctx context.Context, msg []byte) error {
	isFirst := false
	g.first.Do(func() { isFirst = true; close(g.writing) })
	if isFirst {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.clientWS.WriteMessage(ctx, msg)
}

// written returns every message the server wrote, once it has finished.
func (c *clientWS) written() []string {
	var got []string
	for {
		select {
		case m := <-c.out:
			got = append(got, string(m))
		default:
			return got
		}
	}
}

func contains(msgs []string, want string) bool {
	for _, m := range msgs {
		if m == want {
			return true
		}
	}
	return false
}

// W1: a reply queued with TrySend just before OnMessage refuses the client
// reaches it ahead of the close frame. The writer used to pick between the
// close request and the queued reply at random, so the reply was sometimes
// lost; with both ready on every round here, the old writer loses it about
// half the time, and the test runs enough rounds to catch that.
func TestNewWebSocketHandlerFlushesQueuedBeforeRefusalClose(t *testing.T) {
	for i := 0; i < 40; i++ {
		c := newGatedWS()
		rejected := make(chan struct{})
		h := NewWebSocketHandler(WebSocketOptions{
			Upgrader:  ctxUpgrader,
			OnConnect: func(_ *http.Request, conn *Conn) error { conn.TrySend([]byte("hello")); return nil },
			OnMessage: func(_ *http.Request, conn *Conn, _ []byte) error {
				if !conn.TrySend([]byte("refused")) {
					t.Error("TrySend(refused) was not queued")
				}
				close(rejected)
				return neutron.ErrForbidden("session revoked")
			},
		})
		_, done := serve(h, testWSRequest(c, "u"))
		<-c.writing // the writer is busy with "hello"
		c.say(t, "command")
		<-rejected
		time.Sleep(2 * time.Millisecond) // let the reader post its close request
		close(c.gate)
		waitDone(t, done, "OnMessage refused")

		got := c.written()
		if !contains(got, "refused") {
			t.Fatalf("round %d: the reply queued before the close was lost; client got %q", i, got)
		}
		if code, why := c.closeStatus(); code != ClosePolicyViolation || why != "session revoked" {
			t.Fatalf("round %d: closed with (%d, %q), want (%d, %q)", i, code, why, ClosePolicyViolation, "session revoked")
		}
	}
}

// W2: SendControl is not dropped when Send is full, is not counted in
// Dropped, and is written ahead of the backlog.
func TestConnSendControlOvertakesFullSendBuffer(t *testing.T) {
	c := newGatedWS()
	conns := make(chan *Conn, 1)
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader:   ctxUpgrader,
		SendBuffer: 4,
		OnConnect:  func(_ *http.Request, conn *Conn) error { conns <- conn; return nil },
	})
	_, done := serve(h, testWSRequest(c, "u"))
	conn := <-conns

	conn.TrySend([]byte("first"))
	<-c.writing // "first" is in the stalled write; the buffer is empty
	for i := 0; i < 4; i++ {
		if !conn.TrySend([]byte("bulk")) {
			t.Fatalf("TrySend %d refused with room in the buffer", i)
		}
	}
	if conn.TrySend([]byte("ack")) {
		t.Fatal("TrySend accepted a message into a full buffer")
	}
	dropped := conn.Dropped()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := conn.SendControl(ctx, []byte("ack")); err != nil {
		t.Fatalf("SendControl on a full Send buffer: %v", err)
	}
	if conn.Dropped() != dropped {
		t.Errorf("SendControl changed Dropped from %d to %d", dropped, conn.Dropped())
	}

	close(c.gate)
	want := []string{"first", "ack", "bulk", "bulk", "bulk", "bulk"}
	for i, w := range want {
		if got := c.next(t); got != w {
			t.Fatalf("message %d = %q, want %q (control lane must overtake the backlog)", i, got, w)
		}
	}

	c.disconnect()
	waitDone(t, done, "the client left")
	if err := conn.SendControl(ctx, []byte("late")); !errors.Is(err, ErrConnClosed) {
		t.Errorf("SendControl after close = %v, want ErrConnClosed", err)
	}
}

// W2: with no writer draining it, a full control lane makes SendControl wait
// for its context, and Unregister releases a waiting caller.
func TestConnSendControlWaitsAndIsReleasedByUnregister(t *testing.T) {
	hub := NewHub()
	conn := NewConn("c", 1)
	hub.Register(conn)
	for i := 0; i < controlBuffer; i++ {
		if err := conn.SendControl(context.Background(), []byte("x")); err != nil {
			t.Fatalf("SendControl %d: %v", i, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := conn.SendControl(ctx, []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SendControl on a full lane = %v, want DeadlineExceeded", err)
	}

	errc := make(chan error, 1)
	go func() { errc <- conn.SendControl(context.Background(), []byte("x")) }()
	time.Sleep(5 * time.Millisecond)
	hub.Unregister(conn)
	select {
	case err := <-errc:
		if !errors.Is(err, ErrConnClosed) {
			t.Errorf("waiting SendControl after Unregister = %v, want ErrConnClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unregister did not release a waiting SendControl")
	}
}

// W3: CloseWith closes from outside the message handler with the chosen
// code and reason, after writing what was queued, and OnClose still runs.
func TestConnCloseWithFromOutsideHandler(t *testing.T) {
	c := newClientWS()
	conns := make(chan *Conn, 1)
	var onClose atomic.Bool
	hub := NewHub()
	h := NewWebSocketHandler(WebSocketOptions{
		Upgrader:  ctxUpgrader,
		Hub:       hub,
		OnConnect: func(_ *http.Request, conn *Conn) error { conns <- conn; return nil },
		OnClose:   func(*http.Request, *Conn) { onClose.Store(true) },
	})
	_, done := serve(h, testWSRequest(statusClientWS{c}, "u"))
	conn := <-conns

	if err := conn.CloseWith(1006, "abnormal"); err == nil {
		t.Error("CloseWith(1006) accepted a reserved code")
	}
	conn.TrySend([]byte("queued"))
	if err := conn.SendControl(context.Background(), []byte("bye")); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWith(ClosePolicyViolation, "session revoked"); err != nil {
		t.Fatalf("CloseWith: %v", err)
	}
	waitDone(t, done, "CloseWith")

	if code, why := c.closeStatus(); code != ClosePolicyViolation || why != "session revoked" {
		t.Errorf("closed with (%d, %q), want (%d, %q)", code, why, ClosePolicyViolation, "session revoked")
	}
	if got := c.written(); len(got) != 2 || !contains(got, "bye") || !contains(got, "queued") {
		t.Errorf("client got %q before the close, want bye and queued", got)
	}
	if !onClose.Load() {
		t.Error("OnClose did not run")
	}
	if hub.ConnectionCount() != 0 {
		t.Error("connection still registered")
	}
	if err := conn.CloseWith(1000, ""); !errors.Is(err, ErrConnClosed) {
		t.Errorf("CloseWith after close = %v, want ErrConnClosed", err)
	}
}

func TestValidCloseCode(t *testing.T) {
	for code, want := range map[int]bool{
		999: false, 1000: true, 1003: true, 1004: false, 1005: false, 1006: false,
		1007: true, 1008: true, 1014: true, 1015: false, 2999: false, 3000: true, 4999: true, 5000: false,
	} {
		if got := validCloseCode(code); got != want {
			t.Errorf("validCloseCode(%d) = %v, want %v", code, got, want)
		}
	}
}
