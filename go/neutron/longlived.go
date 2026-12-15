package neutron

import (
	"context"
	"net/http"
	"sync"
	"time"
)

type ctxKeyTimeout struct{}

type ctxKeyLongLived struct{}

// LongLived marks a route whose response may outlive the server's
// whole-request deadlines: a download, an upload, an SSE stream, a long poll.
// It clears the read and write deadlines for this request with
// http.ResponseController and stops any enclosing Timeout middleware's timer
// (see StopTimeout); a Timeout nested inside it does not arm.
//
// Apply it per route or per group, never globally, so the opt-out is decided
// by the server's routing and not by anything the client sends:
//
//	r.Group("/live", neutron.LongLived()).HandleFunc("GET /events", events)
//	r.Handle("GET /export", neutron.LongLived()(exportHandler))
//
// With the deadlines cleared, nothing bounds how long a stalled client can hold
// the response. A streaming handler should set its own rolling deadline before
// each write (http.ResponseController.SetWriteDeadline), end when the request
// context is done, and end on ShutdownSignal.
func LongLived() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rc := http.NewResponseController(w)
			// ErrNotSupported (a recorder, a writer without Unwrap) leaves
			// the server deadlines in place; nothing else can be done.
			_ = rc.SetReadDeadline(time.Time{})
			_ = rc.SetWriteDeadline(time.Time{})
			ctx := r.Context()
			StopTimeout(ctx)
			next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, ctxKeyLongLived{}, true)))
		})
	}
}

// StopTimeout stops every pending Timeout middleware timer enclosing ctx and
// reports whether one was stopped. The context then reports the deadline of
// whatever encloses it (usually none) and is cancelled only when the request
// ends. A Timeout that has already fired cannot be stopped.
//
// LongLived calls it for a route. Streaming handlers that decide for
// themselves that a request is long-lived (neutronrealtime's, for example)
// call it directly.
func StopTimeout(ctx context.Context) bool {
	stopped := false
	for {
		c, _ := ctx.Value(ctxKeyTimeout{}).(*timeoutContext)
		if c == nil {
			return stopped
		}
		if c.stop() {
			stopped = true
		}
		ctx = c.parent
	}
}

// timeoutContext is Timeout's request context: context.WithTimeout, except the
// timer can be stopped.
//
// Err reports context.DeadlineExceeded when the timer fired, as WithTimeout
// does, and so do contexts derived from it. That is why Done is a channel of
// its own rather than inner's: a child context attached directly to inner's
// cancelCtx would inherit inner's context.Canceled. Children attach through
// AfterFunc instead and read Err from here. Values, and the cause for
// context.Cause, come from inner.
type timeoutContext struct {
	parent   context.Context
	inner    context.Context
	cancel   context.CancelCauseFunc
	deadline time.Time
	timer    *time.Timer
	done     chan struct{}

	mu      sync.Mutex
	err     error
	fired   bool
	stopped bool
}

func newTimeoutContext(parent context.Context, d time.Duration) *timeoutContext {
	inner, cancel := context.WithCancelCause(parent)
	c := &timeoutContext{
		parent:   parent,
		inner:    inner,
		cancel:   cancel,
		deadline: time.Now().Add(d),
		done:     make(chan struct{}),
	}
	context.AfterFunc(inner, c.finish)
	c.timer = time.AfterFunc(d, c.expire)
	return c
}

// expire runs when the timer fires.
func (c *timeoutContext) expire() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.fired = true
	c.mu.Unlock()
	c.cancel(context.DeadlineExceeded)
}

// finish runs once inner is done, for any reason.
func (c *timeoutContext) finish() {
	c.mu.Lock()
	if c.fired {
		c.err = context.DeadlineExceeded
	} else {
		c.err = c.inner.Err()
	}
	c.mu.Unlock()
	close(c.done)
}

// stop disarms the timer; false if it already fired or was already stopped.
func (c *timeoutContext) stop() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fired || c.stopped {
		return false
	}
	c.stopped = true
	c.timer.Stop()
	return true
}

// release ends the context when the request is done, like WithTimeout's cancel.
func (c *timeoutContext) release() {
	c.timer.Stop()
	c.cancel(context.Canceled)
}

func (c *timeoutContext) Deadline() (time.Time, bool) {
	pd, ok := c.parent.Deadline()
	c.mu.Lock()
	stopped := c.stopped
	c.mu.Unlock()
	if stopped || (ok && pd.Before(c.deadline)) {
		return pd, ok
	}
	return c.deadline, true
}

func (c *timeoutContext) Done() <-chan struct{} { return c.done }

func (c *timeoutContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *timeoutContext) Value(key any) any {
	if key == (ctxKeyTimeout{}) {
		return c
	}
	return c.inner.Value(key)
}

// AfterFunc lets derived contexts and context.AfterFunc attach without a
// goroutine each (the context package looks for this method).
func (c *timeoutContext) AfterFunc(f func()) func() bool {
	return context.AfterFunc(c.inner, func() {
		<-c.done
		f()
	})
}

func (c *timeoutContext) String() string { return "neutron.Timeout" }
