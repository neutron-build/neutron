package neutronrealtime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
