package neutron

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestShutdownSignalOutsideRunIsNil(t *testing.T) {
	if ch := ShutdownSignal(context.Background()); ch != nil {
		t.Fatalf("ShutdownSignal outside Run = %v, want nil", ch)
	}
	ch := make(chan struct{})
	ctx := ContextWithShutdownSignal(context.Background(), ch)
	if got := ShutdownSignal(ctx); got != (<-chan struct{})(ch) {
		t.Fatal("ShutdownSignal did not return the channel set by ContextWithShutdownSignal")
	}
	// A derived request context still carries it.
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	if ShutdownSignal(child) == nil {
		t.Fatal("ShutdownSignal lost through a derived context")
	}
}

// startTestRun runs app.run on a loopback port with a test-controlled signal
// channel. It returns the base URL, the channel that starts the drain, and
// the channel run's result arrives on.
func startTestRun(t *testing.T, app *App) (string, chan<- os.Signal, <-chan error) {
	t.Helper()
	quit := make(chan os.Signal, 1)
	addrCh := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() {
		done <- app.run("127.0.0.1:0", runHooks{
			signals:   func() (<-chan os.Signal, func()) { return quit, func() {} },
			listening: func(a net.Addr) { addrCh <- a },
		})
	}()
	select {
	case a := <-addrCh:
		return "http://" + a.String(), quit, done
	case err := <-done:
		t.Fatalf("run returned before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not start listening")
	}
	panic("unreachable")
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// H1: with an SSE-style stream open, the graceful drain ends the stream and
// completes in well under ShutdownTimeout (30s by default), while an ordinary
// in-flight request still runs to completion.
func TestRunEndsStreamsPromptlyOnShutdown(t *testing.T) {
	app := New(WithLogger(quietLogger()))
	slowStarted := make(chan struct{})
	app.Router().HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: hello\n\n")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-ShutdownSignal(r.Context()):
		}
	})
	app.Router().HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		close(slowStarted)
		time.Sleep(300 * time.Millisecond)
		_, _ = io.WriteString(w, "done")
	})

	base, quit, done := startTestRun(t, app)

	resp, err := http.Get(base + "/stream")
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "data: hello") {
		t.Fatalf("first stream line = %q, %v", line, err)
	}

	type result struct {
		body string
		code int
		err  error
	}
	slowRes := make(chan result, 1)
	go func() {
		r, err := http.Get(base + "/slow")
		if err != nil {
			slowRes <- result{err: err}
			return
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		slowRes <- result{string(b), r.StatusCode, err}
	}()
	<-slowStarted

	start := time.Now()
	quit <- syscall.SIGTERM
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drain still waiting on the open stream after 5s")
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("drain took %v with a stream open, want < 1s", elapsed)
	}

	res := <-slowRes
	if res.err != nil || res.code != http.StatusOK || res.body != "done" {
		t.Fatalf("in-flight request during drain = %d %q %v, want 200 \"done\"", res.code, res.body, res.err)
	}
	// The stream ended cleanly rather than being cut.
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("stream did not end cleanly: %v", err)
	}
}

// The signal fires only at the drain: a live server's requests do not see it.
func TestShutdownSignalOpenWhileServing(t *testing.T) {
	app := New(WithLogger(quietLogger()))
	app.Router().HandleFunc("GET /probe", func(w http.ResponseWriter, r *http.Request) {
		ch := ShutdownSignal(r.Context())
		switch {
		case ch == nil:
			_, _ = io.WriteString(w, "nil")
		default:
			select {
			case <-ch:
				_, _ = io.WriteString(w, "closed")
			default:
				_, _ = io.WriteString(w, "open")
			}
		}
	})
	base, quit, done := startTestRun(t, app)
	resp, err := http.Get(base + "/probe")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "open" {
		t.Fatalf("ShutdownSignal while serving = %s, want open", b)
	}
	quit <- syscall.SIGINT
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
}

// A failed bind still rolls back the started lifecycle hooks (GO-11), now
// that Run listens before serving.
func TestRunBindFailureStopsHooks(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	stopped := false
	app := New(WithLogger(quietLogger()), WithLifecycle(LifecycleHook{
		Name:    "probe",
		OnStart: func(context.Context) error { return nil },
		OnStop:  func(context.Context) error { stopped = true; return nil },
	}))
	if err := app.run(ln.Addr().String(), runHooks{}); err == nil {
		t.Fatal("run on a taken port returned nil")
	}
	if !stopped {
		t.Fatal("bind failure did not stop the started hooks")
	}
}

func TestHoldDrainOutsideDrainIsNoOp(t *testing.T) {
	release := HoldDrain(context.Background())
	release()
	release()
}

// Wait returns once every holder has released, and reports the context's
// error while one is still held.
func TestDrainWaitsForHolders(t *testing.T) {
	d := NewDrain()
	ctx := d.Context(context.Background())
	if ShutdownSignal(ctx) == nil {
		t.Fatal("Drain.Context carries no ShutdownSignal")
	}
	if err := d.Wait(context.Background()); err != nil {
		t.Fatalf("Wait with nothing held = %v", err)
	}
	r1, r2 := HoldDrain(ctx), HoldDrain(ctx)
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := d.Wait(short); err != context.DeadlineExceeded {
		t.Fatalf("Wait while held = %v, want DeadlineExceeded", err)
	}
	r1()
	r1() // idempotent: must not release r2's hold
	if got := d.Held(); got != 1 {
		t.Fatalf("Held after one release = %d, want 1", got)
	}
	waited := make(chan error, 1)
	go func() { waited <- d.Wait(context.Background()) }()
	time.Sleep(10 * time.Millisecond)
	r2()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("Wait = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after the last release")
	}
}

// Drain.Start is what RegisterOnShutdown gets, and http.Server runs those
// hooks on every Shutdown call: a second Shutdown must not panic.
func TestDrainStartSurvivesRepeatedShutdown(t *testing.T) {
	d := NewDrain()
	srv := &http.Server{
		Handler:     http.NotFoundHandler(),
		BaseContext: func(net.Listener) context.Context { return d.Context(context.Background()) },
	}
	srv.RegisterOnShutdown(d.Start)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	_ = srv.Shutdown(context.Background())
	_ = srv.Shutdown(context.Background())
	time.Sleep(20 * time.Millisecond) // the hooks run on their own goroutines
	select {
	case <-ShutdownSignal(d.Context(context.Background())):
	default:
		t.Fatal("Start did not close the ShutdownSignal")
	}
}
