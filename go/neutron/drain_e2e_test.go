package neutron_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/neutron-build/neutron/go/neutron"
	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/neutronrealtime/coderws"
)

// Run must not return while WebSocket handlers are still closing their
// connections. http.Server.Shutdown does not wait for hijacked connections,
// so without tracking them Run returned (and the process exited) while the
// writers were still sending the 1001 close frame and OnClose was running:
// with five clients, four saw a bare EOF.
func TestRunWaitsForWebSocketHandlersOnSIGTERM(t *testing.T) {
	const clients = 5
	var connected, closed atomic.Int32
	app := neutron.New(neutron.WithLogger(quietTestLogger()))
	app.Router().Handle("GET /ws", neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader:  coderws.Upgrader(coderws.Options{}),
		Hub:       neutronrealtime.NewHub(),
		OnConnect: func(*http.Request, *neutronrealtime.Conn) error { connected.Add(1); return nil },
		OnClose: func(*http.Request, *neutronrealtime.Conn) {
			// Cleanup that takes a moment, such as flushing state.
			time.Sleep(100 * time.Millisecond)
			closed.Add(1)
		},
	}))

	quit := make(chan os.Signal, 1)
	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- neutron.RunWithSignals(app, "127.0.0.1:0", quit, func(a net.Addr) { addrCh <- a })
	}()
	var addr net.Addr
	select {
	case addr = <-addrCh:
	case err := <-done:
		t.Fatalf("run returned before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not start listening")
	}

	statuses := make(chan websocket.StatusCode, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c, _, err := websocket.Dial(ctx, "ws://"+addr.String()+"/ws", nil)
		cancel()
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.CloseNow()
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := c.Read(context.Background())
			statuses <- websocket.CloseStatus(err)
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for connected.Load() < clients {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d clients connected", connected.Load(), clients)
		}
		time.Sleep(5 * time.Millisecond)
	}

	quit <- syscall.SIGTERM
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return within 10s of SIGTERM")
	}
	// Run returning is the process exiting: everything must be done by now.
	if n := closed.Load(); n != clients {
		t.Errorf("OnClose had finished for %d of %d connections when Run returned", n, clients)
	}
	wg.Wait()
	close(statuses)
	for s := range statuses {
		if s != websocket.StatusGoingAway {
			t.Errorf("client close status = %v, want %v (1001)", s, websocket.StatusGoingAway)
		}
	}
}

func quietTestLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
