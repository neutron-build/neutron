package neutronrealtime

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// sseWriteWindow is the default rolling per-write deadline (SSEOptions.
// WriteTimeout). It replaces the server's whole-response WriteTimeout, which
// would otherwise end every stream that outlives it (App.Run defaults that
// timeout to 10s), while still freeing the handler when a client stops
// reading.
const sseWriteWindow = 30 * time.Second

// sseHeartbeat is the default SSEOptions.Heartbeat.
const sseHeartbeat = 15 * time.Second

// Event is one Server-Sent Event.
type Event struct {
	// ID, when set, is written as the "id:" field. The browser sends the
	// last one it received back as the Last-Event-ID header when it
	// reconnects. It must not contain CR, LF or NUL.
	ID string
	// Name, when set, is written as the "event:" field; the browser
	// dispatches the event under that type instead of "message". It must
	// not contain CR or LF.
	Name string
	// Data is the payload. Each line becomes its own "data:" field (CRLF,
	// CR and LF all end a line), so the client reassembles it joined with
	// "\n" and a line break cannot end the event early or inject fields.
	Data []byte
	// Retry, when positive, is written as the "retry:" field: the delay the
	// client waits before reconnecting, in whole milliseconds (rounded
	// down). It must not be negative.
	Retry time.Duration
}

// SSEOptions configures NewSSEHandler. The zero value is ready to use.
type SSEOptions struct {
	// Heartbeat is how often a comment line (": ping") is written while the
	// stream is otherwise idle, so proxies and load balancers that close
	// quiet connections keep it open and a vanished client is noticed.
	// Default 15s; a negative value disables it.
	Heartbeat time.Duration
	// WriteTimeout is the deadline for each write, renewed before every
	// write. It replaces the server's whole-response WriteTimeout, whether
	// that is longer or shorter, so the server's timeout does not cap the
	// stream's lifetime while a client that stops reading still frees the
	// handler. Default 30s; a negative value clears the deadline entirely.
	WriteTimeout time.Duration
}

// errSSEClosed is returned by Send after the stream has ended.
var errSSEClosed = errors.New("neutronrealtime: SSE stream is closed")

// SSEStream is the writing end of one Server-Sent Events response, handed to
// the function given to NewSSEHandler. Its methods are safe to call from
// several goroutines at once: each event is written and flushed whole, never
// interleaved with another.
type SSEStream struct {
	mu      sync.Mutex
	w       http.ResponseWriter
	rc      *http.ResponseController
	window  time.Duration
	err     error // first write error, or errSSEClosed once the handler returned
	cancel  context.CancelFunc
	lastID  string
	written chan struct{} // receives (non-blocking) after every event, to postpone the heartbeat
}

// Send writes e and flushes it to the client. It returns an error without
// writing anything if e is invalid (a line break in ID or Name, NUL in ID, a
// negative Retry). After a failed write, and after the handler has returned,
// every Send fails; a failed write also cancels the stream's context.
func (s *SSEStream) Send(e Event) error {
	b, err := encodeEvent(e)
	if err != nil {
		return err
	}
	if err := s.write(b); err != nil {
		return err
	}
	select {
	case s.written <- struct{}{}:
	default:
	}
	return nil
}

// LastEventID returns the Last-Event-ID request header: the ID of the last
// event a reconnecting client received, or "" on a first connection. It is
// client input; parse it before trusting it.
func (s *SSEStream) LastEventID() string {
	return s.lastID
}

// write sends one complete frame under the stream lock.
func (s *SSEStream) write(b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.extendLocked()
	_, err := s.w.Write(b)
	if err == nil {
		err = s.rc.Flush()
	}
	if err != nil {
		s.err = err
		s.cancel()
	}
	return err
}

// extendLocked renews the per-write deadline. ErrNotSupported (a recorder,
// or a wrapper without Unwrap) leaves the server's own deadline in force.
func (s *SSEStream) extendLocked() {
	if s.window < 0 {
		_ = s.rc.SetWriteDeadline(time.Time{})
		return
	}
	_ = s.rc.SetWriteDeadline(time.Now().Add(s.window))
}

// close makes every later Send fail; the ResponseWriter must not be used once
// ServeHTTP has returned.
func (s *SSEStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = errSSEClosed
	}
}

// NewSSEHandler returns an http.Handler that serves Server-Sent Events. It
// writes the stream's headers and flushes them at once, then calls fn, and
// the response ends when fn returns.
//
// ctx is cancelled when the client disconnects, when a write fails, and when
// the server starts its graceful drain (neutron.ShutdownSignal), so the
// client reconnects to a live instance; fn must return promptly once ctx is
// done. Because the response has already started, the error fn returns cannot
// reach the client; it is discarded, so log it in fn if it matters.
//
// A stream is long-lived by nature: the handler stops any enclosing
// neutron.Timeout (neutron.StopTimeout) and replaces the server's
// WriteTimeout with a rolling per-write deadline (SSEOptions.WriteTimeout).
// The handler holds the server's drain (neutron.HoldDrain) until it returns.
// Deadlines and flushing both go through http.ResponseController, so a
// middleware that wraps the ResponseWriter must implement Unwrap (all of
// Neutron's do); if the chain cannot flush, the handler answers 500 instead
// of streaming.
//
// To make a stream resumable, give each event an ID and, on reconnect, start
// from LastEventID. Hub.SubscribeFrom does the bookkeeping for a hub room;
// see the example.
func NewSSEHandler(opts SSEOptions, fn func(ctx context.Context, s *SSEStream) error) http.Handler {
	if fn == nil {
		panic("neutronrealtime: NewSSEHandler needs a stream function")
	}
	heartbeat := opts.Heartbeat
	if heartbeat == 0 {
		heartbeat = sseHeartbeat
	}
	window := opts.WriteTimeout
	if window == 0 {
		window = sseWriteWindow
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !canFlush(w) {
			neutron.WriteError(w, r, neutron.ErrInternal("streaming not supported"))
			return
		}
		neutron.StopTimeout(r.Context())
		// The server's drain waits for the stream to end (neutron.HoldDrain).
		defer neutron.HoldDrain(r.Context())()

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		if draining := neutron.ShutdownSignal(ctx); draining != nil {
			go func() {
				select {
				case <-draining:
					cancel()
				case <-ctx.Done():
				}
			}()
		}

		s := &SSEStream{
			w:       w,
			rc:      http.NewResponseController(w),
			window:  window,
			cancel:  cancel,
			lastID:  r.Header.Get("Last-Event-ID"),
			written: make(chan struct{}, 1),
		}

		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no")
		s.mu.Lock()
		s.extendLocked()
		w.WriteHeader(http.StatusOK)
		_ = s.rc.Flush()
		s.mu.Unlock()

		var beats sync.WaitGroup
		if heartbeat > 0 {
			beats.Add(1)
			go func() {
				defer beats.Done()
				s.beat(ctx, heartbeat)
			}()
		}

		_ = fn(ctx, s)

		cancel()
		beats.Wait()
		s.close()
	})
}

// beat writes a comment line whenever the stream has been idle for
// interval, until ctx is done.
func (s *SSEStream) beat(ctx context.Context, interval time.Duration) {
	t := time.NewTimer(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.written:
		case <-t.C:
			if s.write([]byte(sseHeartbeatFrame)) != nil {
				return
			}
		}
		t.Reset(interval)
	}
}

// sseHeartbeatFrame is the comment the heartbeat writes. Clients ignore
// comment lines.
const sseHeartbeatFrame = ": ping\n\n"

// SSEHandler returns an http.Handler that serves Server-Sent Events.
// The stream function receives a send callback; it should block until done.
//
// It is NewSSEHandler with the heartbeat disabled, so it writes the same
// bytes it always has: send(event, data) is Send(Event{Name: event, Data:
// data}). ctx is a context.Context, cancelled on client disconnect and when
// the graceful drain starts.
//
// Deprecated: use NewSSEHandler, which adds event IDs, Last-Event-ID resume,
// a heartbeat and a goroutine-safe SSEStream. SSEHandler will not be removed
// before 1.0.
func SSEHandler(stream func(ctx interface{ Done() <-chan struct{} }, send func(event string, data []byte) error) error) http.Handler {
	return NewSSEHandler(SSEOptions{Heartbeat: -1}, func(ctx context.Context, s *SSEStream) error {
		return stream(ctx, func(event string, data []byte) error {
			return s.Send(Event{Name: event, Data: data})
		})
	})
}

// canFlush reports whether http.ResponseController can flush w: w, or a
// writer reached through its Unwrap chain, implements http.Flusher or
// FlushError. It is the same walk ResponseController.Flush makes, done up
// front so an unflushable chain gets an error response instead of a stream
// that is silently buffered.
func canFlush(w http.ResponseWriter) bool {
	for {
		switch t := w.(type) {
		case http.Flusher, interface{ FlushError() error }:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = t.Unwrap()
		default:
			return false
		}
	}
}

// encodeEvent validates and frames one event: "id:", "event:" and "retry:"
// when set, in that order, then the data lines and a blank line. The bytes
// are pinned by contracts/streaming/sse-framing.json.
func encodeEvent(e Event) ([]byte, error) {
	switch {
	case strings.ContainsAny(e.ID, "\r\n"):
		return nil, errors.New("neutronrealtime: SSE event ID contains a line break")
	case strings.ContainsRune(e.ID, 0):
		return nil, errors.New("neutronrealtime: SSE event ID contains NUL")
	case strings.ContainsAny(e.Name, "\r\n"):
		return nil, errors.New("neutronrealtime: SSE event name contains a line break")
	case e.Retry < 0:
		return nil, errors.New("neutronrealtime: SSE retry is negative")
	}
	var b bytes.Buffer
	if e.ID != "" {
		b.WriteString("id: ")
		b.WriteString(e.ID)
		b.WriteByte('\n')
	}
	if e.Name != "" {
		b.WriteString("event: ")
		b.WriteString(e.Name)
		b.WriteByte('\n')
	}
	if e.Retry > 0 {
		b.WriteString("retry: ")
		b.WriteString(strconv.FormatInt(e.Retry.Milliseconds(), 10))
		b.WriteByte('\n')
	}
	writeData(&b, e.Data)
	return b.Bytes(), nil
}

// encodeSSE frames an event with only a name and data, unvalidated.
func encodeSSE(event string, data []byte) []byte {
	var b bytes.Buffer
	if event != "" {
		b.WriteString("event: ")
		b.WriteString(event)
		b.WriteByte('\n')
	}
	writeData(&b, data)
	return b.Bytes()
}

// writeData writes the data fields and the blank line that ends an event.
// Each line of data becomes its own "data:" field (CRLF, CR and LF all end a
// line, as the SSE parser treats them), so the client reassembles the
// payload with "\n" and a line break inside data can neither end the event
// early nor smuggle in event:, id: or retry: fields.
func writeData(b *bytes.Buffer, data []byte) {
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
}
