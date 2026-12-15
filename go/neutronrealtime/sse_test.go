package neutronrealtime

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

func TestSSEHandler(t *testing.T) {
	handler := SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		if err := send("message", []byte(`{"hello":"world"}`)); err != nil {
			return err
		}
		return nil
	})

	w := httptest.NewRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest("GET", "/events", nil).WithContext(ctx)
	handler.ServeHTTP(w, r)

	body := w.Body.String()
	if !strings.Contains(body, "event: message") {
		t.Errorf("body missing event line: %q", body)
	}
	if !strings.Contains(body, `data: {"hello":"world"}`) {
		t.Errorf("body missing data line: %q", body)
	}

	ct := w.Header().Get("Content-Type")
	if ct != "text/event-stream" {
		t.Errorf("Content-Type = %q", ct)
	}

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", w.Code)
	}
}

// noFlushWriter hides the recorder's Flush so the handler sees a plain
// http.ResponseWriter, as it would behind a proxy that buffers.
type noFlushWriter struct {
	w *httptest.ResponseRecorder
}

func (n *noFlushWriter) Header() http.Header         { return n.w.Header() }
func (n *noFlushWriter) Write(b []byte) (int, error) { return n.w.Write(b) }
func (n *noFlushWriter) WriteHeader(code int)        { n.w.WriteHeader(code) }

func TestSSEWithoutFlusherIsProblem(t *testing.T) {
	handler := SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		t.Error("stream must not start when the writer cannot flush")
		return nil
	})

	w := httptest.NewRecorder()
	handler.ServeHTTP(&noFlushWriter{w: w}, httptest.NewRequest("GET", "/events", nil))

	assertProblem(t, w, http.StatusInternalServerError, "internal", "Internal Server Error")
}

// unwrapOnly is a middleware-style wrapper that does not implement Flush
// itself but exposes the writer it wraps.
type unwrapOnly struct{ http.ResponseWriter }

func (u unwrapOnly) Unwrap() http.ResponseWriter { return u.ResponseWriter }

// Flushing goes through http.ResponseController, like the write deadline, so
// a wrapper only needs Unwrap. A direct http.Flusher assertion used to refuse
// such a chain with a 500.
func TestSSEFlushesThroughUnwrap(t *testing.T) {
	handler := SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		return send("message", []byte("hi"))
	})
	w := httptest.NewRecorder()
	handler.ServeHTTP(unwrapOnly{w}, httptest.NewRequest("GET", "/events", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", w.Code, w.Body.String())
	}
	if !w.Flushed {
		t.Error("the stream was never flushed")
	}
	if got := w.Body.String(); got != "event: message\ndata: hi\n\n" {
		t.Errorf("body = %q", got)
	}
}

// A stream outlives the server's WriteTimeout: each write gets a rolling
// deadline instead. Before this, every SSE stream served by App.Run ended
// after the 10s default WriteTimeout with an unexpected EOF.
func TestSSEOutlivesServerWriteTimeout(t *testing.T) {
	handler := SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		for i := 0; i < 8; i++ {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(100 * time.Millisecond):
			}
			if err := send("tick", []byte("x")); err != nil {
				return err
			}
		}
		return nil
	})
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.WriteTimeout = 300 * time.Millisecond
	srv.Start()
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("stream cut short after %d events: %v", strings.Count(string(body), "event: tick"), err)
	}
	if n := strings.Count(string(body), "event: tick"); n != 8 {
		t.Fatalf("got %d events, want 8", n)
	}
}

// tickStream sends n "tick" events 100ms apart, so with n=8 it lasts about
// 800ms.
func tickStream(n int) func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
	return func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		for i := 0; i < n; i++ {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(100 * time.Millisecond):
			}
			if err := send("tick", []byte("x")); err != nil {
				return err
			}
		}
		return nil
	}
}

// The rolling deadline reaches the connection through every writer the
// default middleware stack wraps around the handler (they expose Unwrap), and
// flushing goes through them too, so events arrive as they are sent even with
// gzip in the chain. Timeout is left out: it caps the request on purpose.
func TestSSEOutlivesWriteTimeoutBehindDefaultStack(t *testing.T) {
	stack := neutron.Chain(neutron.DefaultStack(neutron.DefaultStackConfig{
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		CORS:      &neutron.CORSOptions{AllowOrigins: []string{"*"}},
		Compress:  true,
		RateLimit: &neutron.RateLimitConfig{RPS: 100, Burst: 100},
		OTel:      &neutron.OTelOptions{ServiceName: "sse-test"},
	})...)

	srv := httptest.NewUnstartedServer(stack(SSEHandler(tickStream(8))))
	srv.Config.WriteTimeout = 300 * time.Millisecond
	srv.Start()
	defer srv.Close()

	// The client's transport asks for gzip and decompresses transparently.
	start := time.Now()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !resp.Uncompressed {
		t.Fatal("response was not gzip-encoded; the test no longer exercises Compress")
	}

	var body strings.Builder
	var firstEvent time.Duration
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		body.Write(buf[:n])
		if firstEvent == 0 && strings.Contains(body.String(), "event: tick") {
			firstEvent = time.Since(start)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("stream cut short after %d events: %v", strings.Count(body.String(), "event: tick"), err)
		}
	}
	if n := strings.Count(body.String(), "event: tick"); n != 8 {
		t.Fatalf("got %d events, want 8", n)
	}
	if firstEvent > 600*time.Millisecond {
		t.Errorf("first event arrived after %v; the stack buffered it instead of flushing", firstEvent)
	}
}

// Line breaks inside data are framed as separate data fields, so a payload
// can neither end its event early nor inject fields; a line break in the
// event name is refused.
func TestSSEFramesMultilineData(t *testing.T) {
	cases := map[string]string{
		"one":                        "data: one\n\n",
		"":                           "data: \n\n",
		"a\nb":                       "data: a\ndata: b\n\n",
		"a\r\nb\rc":                  "data: a\ndata: b\ndata: c\n\n",
		"x\n\nevent: admin\ndata: y": "data: x\ndata: \ndata: event: admin\ndata: data: y\n\n",
		"trailing\n":                 "data: trailing\ndata: \n\n",
	}
	for in, want := range cases {
		if got := string(encodeSSE("", []byte(in))); got != want {
			t.Errorf("encodeSSE(%q) = %q, want %q", in, got, want)
		}
	}
	if got := string(encodeSSE("msg", []byte("a\nb"))); got != "event: msg\ndata: a\ndata: b\n\n" {
		t.Errorf("with event: %q", got)
	}

	var sendErr error
	handler := SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		sendErr = send("evil\ndata: x", []byte("y"))
		return nil
	})
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/events", nil))
	if sendErr == nil {
		t.Fatal("expected an error for an event name with a line break")
	}
	if strings.Contains(w.Body.String(), "evil") {
		t.Fatalf("refused event leaked into the stream: %q", w.Body.String())
	}
}
