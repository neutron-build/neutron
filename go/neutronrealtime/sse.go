package neutronrealtime

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// sseWriteWindow bounds each SSE write. It replaces the server's
// whole-response WriteTimeout, which would otherwise end every stream that
// outlives it (App.Run defaults that timeout to 10s), with a rolling
// per-write deadline that still frees the handler when a client stops
// reading.
var sseWriteWindow = 30 * time.Second

// SSEHandler returns an http.Handler that serves Server-Sent Events.
// The stream function receives a send callback; it should block until done.
//
// The server's WriteTimeout does not cap the stream's lifetime: each write
// gets its own deadline instead, when the ResponseWriter chain supports
// http.ResponseController (wrappers must implement Unwrap). A send that
// cannot complete within that window returns an error.
func SSEHandler(stream func(ctx interface{ Done() <-chan struct{} }, send func(event string, data []byte) error) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			neutron.WriteError(w, r, neutron.ErrInternal("streaming not supported"))
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		rc := http.NewResponseController(w)
		extend := func() {
			// ErrNotSupported (e.g. a recorder, or a wrapper without Unwrap)
			// leaves the server's own deadline in force.
			_ = rc.SetWriteDeadline(time.Now().Add(sseWriteWindow))
		}
		extend()
		w.WriteHeader(http.StatusOK)
		flusher.Flush()

		send := func(event string, data []byte) error {
			if strings.ContainsAny(event, "\r\n") {
				return fmt.Errorf("neutronrealtime: SSE event name contains a line break")
			}
			extend()
			if _, err := w.Write(encodeSSE(event, data)); err != nil {
				return err
			}
			flusher.Flush()
			return nil
		}

		_ = stream(r.Context(), send)
	})
}

// encodeSSE frames one event. Each line of data becomes its own "data:" field
// (CRLF, CR and LF all end a line, as the SSE parser treats them), so the
// client reassembles the payload with "\n" and a line break inside data can
// neither end the event early nor smuggle in event:, id: or retry: fields.
func encodeSSE(event string, data []byte) []byte {
	var b bytes.Buffer
	if event != "" {
		b.WriteString("event: ")
		b.WriteString(event)
		b.WriteByte('\n')
	}
	for {
		i := bytes.IndexAny(data, "\r\n")
		if i < 0 {
			break
		}
		b.WriteString("data: ")
		b.Write(data[:i])
		b.WriteByte('\n')
		if data[i] == '\r' && i+1 < len(data) && data[i+1] == '\n' {
			i++
		}
		data = data[i+1:]
	}
	b.WriteString("data: ")
	b.Write(data)
	b.WriteString("\n\n")
	return b.Bytes()
}
