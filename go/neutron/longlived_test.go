package neutron

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// serveTimeoutCtx runs h behind Timeout(d) through a recorder.
func serveTimeoutCtx(d time.Duration, h http.HandlerFunc) {
	Timeout(d)(h).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
}

// Timeout's context must keep context.WithTimeout's observable behaviour:
// the planned deadline, DeadlineExceeded from Err and Cause, inherited by
// derived contexts, and cancellation once the handler returns.
func TestTimeoutContextBehavesLikeWithTimeout(t *testing.T) {
	var after context.Context
	serveTimeoutCtx(40*time.Millisecond, func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		after = ctx
		dl, ok := ctx.Deadline()
		if !ok || time.Until(dl) > 40*time.Millisecond || time.Until(dl) < 0 {
			t.Errorf("Deadline() = %v, %v; want about 40ms ahead", dl, ok)
		}
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		valued := context.WithValue(ctx, ctxKeyTimeout{}, "x")
		afterFired := make(chan struct{})
		context.AfterFunc(ctx, func() { close(afterFired) })

		if ctx.Err() != nil {
			t.Errorf("Err before the deadline = %v", ctx.Err())
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timeout context never fired")
		}
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Errorf("Err = %v, want DeadlineExceeded", ctx.Err())
		}
		if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
			t.Errorf("Cause = %v, want DeadlineExceeded", context.Cause(ctx))
		}
		<-child.Done()
		if !errors.Is(child.Err(), context.DeadlineExceeded) {
			t.Errorf("derived Err = %v, want DeadlineExceeded", child.Err())
		}
		<-valued.Done()
		if !errors.Is(valued.Err(), context.DeadlineExceeded) {
			t.Errorf("WithValue child Err = %v, want DeadlineExceeded", valued.Err())
		}
		<-afterFired
		late, cancelLate := context.WithCancel(ctx)
		defer cancelLate()
		if !errors.Is(late.Err(), context.DeadlineExceeded) {
			t.Errorf("context derived after expiry Err = %v", late.Err())
		}
		if StopTimeout(ctx) {
			t.Error("StopTimeout reported stopping a timeout that already fired")
		}
	})
	if after.Err() == nil {
		t.Fatal("context still live after the handler returned")
	}

	// A handler that returns early cancels the context (WithTimeout's cancel).
	serveTimeoutCtx(time.Hour, func(w http.ResponseWriter, r *http.Request) { after = r.Context() })
	select {
	case <-after.Done():
	case <-time.After(time.Second):
		t.Fatal("context not released when the handler returned")
	}
	if !errors.Is(after.Err(), context.Canceled) {
		t.Fatalf("released Err = %v, want Canceled", after.Err())
	}
}

func TestTimeoutContextFollowsParent(t *testing.T) {
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKeyRequestID, "rid"))
	req := httptest.NewRequest("GET", "/", nil).WithContext(parent)
	Timeout(time.Hour)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if RequestIDFromContext(r.Context()) != "rid" {
			t.Error("parent value not visible through the timeout context")
		}
		cancel()
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
			t.Fatal("parent cancellation did not propagate")
		}
		if !errors.Is(r.Context().Err(), context.Canceled) {
			t.Errorf("Err = %v, want Canceled", r.Context().Err())
		}
	})).ServeHTTP(httptest.NewRecorder(), req)

	// A shorter parent deadline is the one reported.
	short, cancelShort := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelShort()
	want, _ := short.Deadline()
	req = httptest.NewRequest("GET", "/", nil).WithContext(short)
	Timeout(time.Hour)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, ok := r.Context().Deadline(); !ok || !got.Equal(want) {
			t.Errorf("Deadline = %v, %v; want the parent's %v", got, ok, want)
		}
	})).ServeHTTP(httptest.NewRecorder(), req)
}

func TestStopTimeout(t *testing.T) {
	if StopTimeout(context.Background()) {
		t.Error("StopTimeout without a Timeout reported true")
	}
	// Nested Timeouts are all stopped, through a derived context.
	h := Timeout(30 * time.Millisecond)(Timeout(20 * time.Millisecond)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		derived, cancel := context.WithCancel(r.Context())
		defer cancel()
		if !StopTimeout(derived) {
			t.Error("StopTimeout = false with two pending timeouts")
		}
		if StopTimeout(derived) {
			t.Error("second StopTimeout = true; nothing was left to stop")
		}
		if dl, ok := r.Context().Deadline(); ok {
			t.Errorf("stopped context still reports deadline %v", dl)
		}
		time.Sleep(80 * time.Millisecond)
		if err := r.Context().Err(); err != nil {
			t.Errorf("stopped timeout still cancelled the request: %v", err)
		}
		if err := derived.Err(); err != nil {
			t.Errorf("derived context cancelled after stop: %v", err)
		}
	})))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
}

// A Timeout nested inside LongLived does not arm.
func TestLongLivedDisarmsInnerTimeout(t *testing.T) {
	h := LongLived()(Timeout(10 * time.Millisecond)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.Context().Deadline(); ok {
			t.Error("Timeout inside LongLived set a deadline")
		}
		time.Sleep(40 * time.Millisecond)
		if r.Context().Err() != nil {
			t.Error("Timeout inside LongLived cancelled the request")
		}
	})))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
}

// streamTicks writes n lines 100ms apart, stopping early when the request
// context ends or a write fails. It is the "same handler" for both routes.
func streamTicks(n int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		for i := 0; i < n; i++ {
			if _, err := fmt.Fprintf(w, "tick %d\n", i); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

// startAppServer serves app through the http.Server Run would build.
func startAppServer(t *testing.T, app *App) *httptest.Server {
	t.Helper()
	srv := app.newServer("")
	ts := httptest.NewUnstartedServer(srv.Handler)
	ts.Config.ReadTimeout = srv.ReadTimeout
	ts.Config.ReadHeaderTimeout = srv.ReadHeaderTimeout
	ts.Config.WriteTimeout = srv.WriteTimeout
	ts.Config.IdleTimeout = srv.IdleTimeout
	ts.Start()
	t.Cleanup(ts.Close)
	return ts
}

func countTicks(t *testing.T, url string, hdr map[string]string) (int, error) {
	t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return strings.Count(string(body), "tick "), err
}

// H2 gate: a LongLived route streams for 1s under WriteTimeout=300ms and
// Timeout(100ms); the same handler without it is cut by each of them.
func TestLongLivedRouteOutlivesServerDeadlines(t *testing.T) {
	cfg := &Config{Server: ServerConfig{ReadTimeout: 5 * time.Second, WriteTimeout: 300 * time.Millisecond}}

	app := New(WithLogger(quietLogger()), WithConfig(cfg), WithMiddleware(Timeout(100*time.Millisecond)))
	app.Router().HandleFunc("GET /plain", streamTicks(10))
	app.Router().Group("/live", LongLived()).HandleFunc("GET /stream", streamTicks(10))
	ts := startAppServer(t, app)

	if n, err := countTicks(t, ts.URL+"/live/stream", nil); n != 10 || err != nil {
		t.Fatalf("LongLived route: %d/10 ticks, err %v", n, err)
	}
	if n, _ := countTicks(t, ts.URL+"/plain", nil); n >= 10 {
		t.Fatalf("route without LongLived streamed all %d ticks past Timeout(100ms)", n)
	}

	// Server WriteTimeout alone (no Timeout middleware) also cuts the plain route.
	app2 := New(WithLogger(quietLogger()), WithConfig(cfg))
	app2.Router().HandleFunc("GET /plain", streamTicks(10))
	app2.Router().Handle("GET /live", LongLived()(streamTicks(10)))
	ts2 := startAppServer(t, app2)
	if n, err := countTicks(t, ts2.URL+"/live", nil); n != 10 || err != nil {
		t.Fatalf("LongLived route under WriteTimeout: %d/10 ticks, err %v", n, err)
	}
	if n, err := countTicks(t, ts2.URL+"/plain", nil); n >= 10 && err == nil {
		t.Fatalf("route without LongLived outlived WriteTimeout=300ms (%d ticks)", n)
	}
}

// The opt-out is routing, not headers: a client cannot claim to be a stream.
func TestTimeoutIgnoresStreamingRequestHeaders(t *testing.T) {
	got := make(chan error, 1)
	app := New(WithLogger(quietLogger()), WithMiddleware(Timeout(50*time.Millisecond)))
	app.Router().HandleFunc("GET /work", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			got <- r.Context().Err()
		case <-time.After(2 * time.Second):
			got <- nil
		}
	})
	h := app.Handler()
	req := httptest.NewRequest("GET", "/work", nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if err := <-got; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Accept: text/event-stream on a normal route: ctx err %v, want DeadlineExceeded", err)
	}
}

func TestServerTimeoutFields(t *testing.T) {
	srv := New().newServer(":0")
	if srv.ReadTimeout != 5*time.Second || srv.ReadHeaderTimeout != 5*time.Second ||
		srv.WriteTimeout != 10*time.Second || srv.IdleTimeout != 120*time.Second {
		t.Fatalf("default server timeouts = read %v header %v write %v idle %v",
			srv.ReadTimeout, srv.ReadHeaderTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
	// A config written before the new fields existed passes zero through, so
	// net/http falls back to ReadTimeout for both, as it always did.
	old := New(WithConfig(&Config{Server: ServerConfig{ReadTimeout: 7 * time.Second, WriteTimeout: 9 * time.Second}})).newServer(":0")
	if old.ReadHeaderTimeout != 0 || old.IdleTimeout != 0 || old.ReadTimeout != 7*time.Second || old.WriteTimeout != 9*time.Second {
		t.Fatalf("legacy config server = read %v header %v write %v idle %v",
			old.ReadTimeout, old.ReadHeaderTimeout, old.WriteTimeout, old.IdleTimeout)
	}
}

// Behavioural check of that fallback: with only ReadTimeout set, a client
// that never finishes its request headers is disconnected at ReadTimeout.
func TestLegacyConfigHeaderReadFallsBackToReadTimeout(t *testing.T) {
	app := New(WithLogger(quietLogger()), WithConfig(&Config{Server: ServerConfig{ReadTimeout: 200 * time.Millisecond}}))
	ts := startAppServer(t, app)
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: x\r\n"); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	start := time.Now()
	_, _ = io.ReadAll(conn)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("slow-header connection held for %v; want closed near ReadTimeout (200ms)", elapsed)
	}
}
