package neutronrealtime

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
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
// gzip in the chain. Timeout is covered by TestSSEStopsEnclosingTimeout.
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

// The framing golden file is shared with the other SDKs.
func TestSSEFramingGolden(t *testing.T) {
	raw, err := os.ReadFile("../../contracts/streaming/sse-framing.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Version   int    `json:"version"`
		Heartbeat string `json:"heartbeat"`
		Cases     []struct {
			Name  string `json:"name"`
			Event struct {
				ID      string `json:"id"`
				Event   string `json:"event"`
				Data    string `json:"data"`
				RetryMS int64  `json:"retry_ms"`
			} `json:"event"`
			Bytes string `json:"bytes"`
			Error bool   `json:"error"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	if golden.Version != 1 || len(golden.Cases) == 0 {
		t.Fatalf("unexpected golden file: version %d, %d cases", golden.Version, len(golden.Cases))
	}
	if golden.Heartbeat != sseHeartbeatFrame {
		t.Errorf("heartbeat = %q, golden %q", sseHeartbeatFrame, golden.Heartbeat)
	}
	for _, tc := range golden.Cases {
		e := Event{
			ID:    tc.Event.ID,
			Name:  tc.Event.Event,
			Data:  []byte(tc.Event.Data),
			Retry: time.Duration(tc.Event.RetryMS) * time.Millisecond,
		}
		got, err := encodeEvent(e)
		switch {
		case tc.Error && err == nil:
			t.Errorf("%s: framed %q, want an error", tc.Name, got)
		case !tc.Error && err != nil:
			t.Errorf("%s: %v", tc.Name, err)
		case !tc.Error && string(got) != tc.Bytes:
			t.Errorf("%s:\n got %q\nwant %q", tc.Name, got, tc.Bytes)
		}
	}
}

// An invalid event is refused by Send and nothing reaches the stream.
func TestSSESendRefusesInvalidEventWithoutWriting(t *testing.T) {
	bad := []Event{
		{ID: "1\nevent: admin"},
		{ID: "1\x002"},
		{Name: "evil\r"},
		{Retry: -time.Second},
	}
	handler := NewSSEHandler(SSEOptions{Heartbeat: -1}, func(ctx context.Context, s *SSEStream) error {
		for _, e := range bad {
			if err := s.Send(e); err == nil {
				t.Errorf("Send(%+v) succeeded", e)
			}
		}
		return s.Send(Event{Data: []byte("ok")})
	})
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/events", nil))
	if got := w.Body.String(); got != "data: ok\n\n" {
		t.Fatalf("body = %q", got)
	}
}

// LastEventID reports the header a reconnecting browser sends; Send fails
// once the handler has returned, since the ResponseWriter is gone.
func TestSSELastEventIDAndSendAfterReturn(t *testing.T) {
	var stream *SSEStream
	handler := NewSSEHandler(SSEOptions{}, func(ctx context.Context, s *SSEStream) error {
		if got := s.LastEventID(); got != "41" {
			t.Errorf("LastEventID = %q, want 41", got)
		}
		stream = s
		return s.Send(Event{ID: "42", Data: []byte("x")})
	})
	r := httptest.NewRequest("GET", "/events", nil)
	r.Header.Set("Last-Event-ID", "41")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if got := w.Body.String(); got != "id: 42\ndata: x\n\n" {
		t.Fatalf("body = %q", got)
	}
	if err := stream.Send(Event{Data: []byte("late")}); err == nil {
		t.Fatal("Send after the handler returned succeeded")
	}
	if strings.Contains(w.Body.String(), "late") {
		t.Fatal("a late Send reached the response")
	}
}

// An idle stream gets heartbeat comments; a busy one is not interrupted by
// them more than the interval allows.
func TestSSEHeartbeatOnIdleStream(t *testing.T) {
	handler := NewSSEHandler(SSEOptions{Heartbeat: 30 * time.Millisecond}, func(ctx context.Context, s *SSEStream) error {
		<-ctx.Done()
		return nil
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)
	for i := 0; i < 3; i++ {
		frame, err := readFrame(br)
		if err != nil {
			t.Fatalf("heartbeat %d: %v", i, err)
		}
		if frame != sseHeartbeatFrame {
			t.Fatalf("frame %d = %q, want a heartbeat", i, frame)
		}
	}
}

// Heartbeats are postponed while events flow, and disabled with a negative
// interval.
func TestSSEHeartbeatOnlyWhenIdleAndDisabledWhenNegative(t *testing.T) {
	for _, tc := range []struct {
		name      string
		heartbeat time.Duration
	}{{"busy", 80 * time.Millisecond}, {"disabled", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			handler := NewSSEHandler(SSEOptions{Heartbeat: tc.heartbeat}, func(ctx context.Context, s *SSEStream) error {
				for i := 0; i < 15; i++ {
					time.Sleep(20 * time.Millisecond)
					if err := s.Send(Event{Data: []byte("x")}); err != nil {
						return err
					}
				}
				return nil
			})
			srv := httptest.NewServer(handler)
			defer srv.Close()
			resp, err := http.Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(body), ": ping") {
				t.Fatalf("heartbeat written on a stream that was never idle: %q", body)
			}
			if n := strings.Count(string(body), "data: x"); n != 15 {
				t.Fatalf("%d events, want 15", n)
			}
		})
	}
}

// readFrame reads up to and including the blank line that ends a frame.
func readFrame(br *bufio.Reader) (string, error) {
	var b strings.Builder
	for {
		line, err := br.ReadString('\n')
		b.WriteString(line)
		if err != nil {
			return b.String(), err
		}
		if line == "\n" {
			return b.String(), nil
		}
	}
}

// Many goroutines sending at once, with heartbeats in between: every frame
// arrives whole, never interleaved with another.
func TestSSEConcurrentSendsDoNotInterleave(t *testing.T) {
	const senders, each = 32, 50
	handler := NewSSEHandler(SSEOptions{Heartbeat: time.Millisecond}, func(ctx context.Context, s *SSEStream) error {
		var wg sync.WaitGroup
		for g := 0; g < senders; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < each; i++ {
					id := fmt.Sprintf("%d-%d", g, i)
					data := []byte(fmt.Sprintf("first %s\nsecond %s\r\nthird %s", id, id, id))
					if err := s.Send(Event{ID: id, Name: "multi", Data: data}); err != nil {
						t.Errorf("Send: %v", err)
						return
					}
				}
			}()
		}
		wg.Wait()
		return nil
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	seen := make(map[string]bool)
	for {
		frame, err := readFrame(br)
		if err == io.EOF && frame == "" {
			break
		}
		if err != nil {
			t.Fatalf("read: %v (after %d events)", err, len(seen))
		}
		if frame == sseHeartbeatFrame {
			continue
		}
		var id string
		if _, err := fmt.Sscanf(frame, "id: %s\n", &id); err != nil {
			t.Fatalf("frame does not start with an id: %q", frame)
		}
		want := fmt.Sprintf("id: %s\nevent: multi\ndata: first %s\ndata: second %s\ndata: third %s\n\n", id, id, id, id)
		if frame != want {
			t.Fatalf("interleaved frame:\n got %q\nwant %q", frame, want)
		}
		if seen[id] {
			t.Fatalf("event %s delivered twice", id)
		}
		seen[id] = true
	}
	if len(seen) != senders*each {
		t.Fatalf("%d events, want %d", len(seen), senders*each)
	}
}

// drainingServer is an httptest server wired the way App.Run wires its own:
// ShutdownSignal fires when Shutdown starts the drain.
func drainingServer(h http.Handler) *httptest.Server {
	srv := httptest.NewUnstartedServer(h)
	draining := make(chan struct{})
	srv.Config.BaseContext = func(net.Listener) context.Context {
		return neutron.ContextWithShutdownSignal(context.Background(), draining)
	}
	srv.Config.RegisterOnShutdown(sync.OnceFunc(func() { close(draining) }))
	srv.Start()
	return srv
}

// When the graceful drain starts, an open stream ends promptly, so Shutdown
// does not wait out its timeout and the client reconnects elsewhere. The
// deprecated SSEHandler behaves the same.
func TestSSEEndsOnShutdown(t *testing.T) {
	waitDone := func(ctx context.Context, s *SSEStream) error {
		if err := s.Send(Event{Data: []byte("open")}); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}
	handlers := map[string]http.Handler{
		"NewSSEHandler": NewSSEHandler(SSEOptions{}, waitDone),
		"SSEHandler": SSEHandler(func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
			if err := send("", []byte("open")); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		}),
	}
	for name, h := range handlers {
		t.Run(name, func(t *testing.T) {
			srv := drainingServer(h)
			defer srv.Close()

			resp, err := http.Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			br := bufio.NewReader(resp.Body)
			if frame, err := readFrame(br); err != nil || frame != "data: open\n\n" {
				t.Fatalf("first frame %q, %v", frame, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			start := time.Now()
			if err := srv.Config.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if d := time.Since(start); d > time.Second {
				t.Fatalf("Shutdown took %v with a stream open", d)
			}
			if rest, err := io.ReadAll(br); err != nil || len(rest) != 0 {
				t.Fatalf("after shutdown: %q, %v; want a clean end of stream", rest, err)
			}
		})
	}
}

// The handler stops an enclosing neutron.Timeout: a stream is long-lived by
// nature, and Timeout would otherwise cancel it.
func TestSSEStopsEnclosingTimeout(t *testing.T) {
	handler := neutron.Timeout(100 * time.Millisecond)(NewSSEHandler(SSEOptions{}, func(ctx context.Context, s *SSEStream) error {
		for i := 0; i < 5; i++ {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(60 * time.Millisecond):
			}
			if err := s.Send(Event{Name: "tick", Data: []byte("x")}); err != nil {
				return err
			}
		}
		return nil
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if n := strings.Count(string(body), "event: tick"); err != nil || n != 5 {
		t.Fatalf("got %d events (%v); Timeout cut the stream", n, err)
	}
}

// A client that goes away cancels the stream's context, so the stream
// function returns and the heartbeat stops.
func TestSSEClientDisconnectCancelsContext(t *testing.T) {
	returned := make(chan struct{})
	handler := NewSSEHandler(SSEOptions{Heartbeat: 10 * time.Millisecond}, func(ctx context.Context, s *SSEStream) error {
		defer close(returned)
		<-ctx.Done()
		return nil
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("stream function still running after the client left")
	}
}
