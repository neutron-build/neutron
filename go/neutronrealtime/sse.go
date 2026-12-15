package neutronrealtime

import (
	"fmt"
	"net/http"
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
			extend()
			if event != "" {
				if _, err := fmt.Fprintf(w, "event: %s\n", event); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return err
			}
			flusher.Flush()
			return nil
		}

		_ = stream(r.Context(), send)
	})
}
