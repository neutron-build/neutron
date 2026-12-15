package neutron

import (
	"context"
	"sync"
)

type ctxKeyShutdown struct{}

type ctxKeyDrain struct{}

// ShutdownSignal returns a channel that is closed when the server starts its
// graceful drain. Outside App.Run (or a server wired with a Drain or
// ContextWithShutdownSignal) it returns nil, which never fires in a select.
//
// http.Server.Shutdown waits for in-flight requests but does not cancel
// their contexts, and it does not track hijacked connections. A response
// that only ends when its client leaves (an SSE stream, a long poll, a
// WebSocket) would therefore hold the drain until ShutdownTimeout and then
// be cut by Close. Such handlers select on this channel and end on their
// own: an SSE stream returns so the client reconnects to a live instance, a
// WebSocket closes with status 1001 (going away). Ordinary requests ignore
// it and drain normally. A handler that hijacks its connection also calls
// HoldDrain, so the server waits for it to finish closing.
//
//	select {
//	case <-r.Context().Done():
//	case <-neutron.ShutdownSignal(r.Context()):
//	case msg := <-updates:
//		// ...
//	}
func ShutdownSignal(ctx context.Context) <-chan struct{} {
	ch, _ := ctx.Value(ctxKeyShutdown{}).(<-chan struct{})
	return ch
}

// ContextWithShutdownSignal returns a copy of ctx whose ShutdownSignal is ch.
//
// It sets the signal only. A server that also wants to wait for hijacked
// connections (WebSockets) to finish closing uses a Drain, whose Context
// sets both the signal and the group HoldDrain joins.
func ContextWithShutdownSignal(ctx context.Context, ch <-chan struct{}) context.Context {
	return context.WithValue(ctx, ctxKeyShutdown{}, ch)
}

// HoldDrain registers a long-lived handler with the server's graceful drain
// and returns the function that releases it; call it once the handler has
// finished, typically with defer:
//
//	defer neutron.HoldDrain(r.Context())()
//
// http.Server.Shutdown does not wait for hijacked connections, so without
// this the server (App.Run, and the process with it) can return while a
// WebSocket handler is still sending its 1001 close frame or running its
// cleanup. App.Run waits for every held handler after Shutdown, within
// ShutdownTimeout. Call HoldDrain before hijacking: until then the server
// still counts the request as in flight.
//
// The neutronrealtime WebSocket and SSE handlers call it themselves. Outside
// App.Run or a Drain it does nothing. The release function may be called
// more than once.
func HoldDrain(ctx context.Context) (release func()) {
	d, _ := ctx.Value(ctxKeyDrain{}).(*Drain)
	if d == nil {
		return func() {}
	}
	d.hold()
	return sync.OnceFunc(d.release)
}

// Drain coordinates the graceful drain of long-lived responses for an
// http.Server. App.Run uses one itself; an application that runs its own
// http.Server around App.Handler() wires one in the same way:
//
//	drain := neutron.NewDrain()
//	srv := &http.Server{
//		Handler: app.Handler(),
//		BaseContext: func(net.Listener) context.Context {
//			return drain.Context(context.Background())
//		},
//	}
//	srv.RegisterOnShutdown(drain.Start)
//	// ... on SIGTERM:
//	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
//	defer cancel()
//	_ = srv.Shutdown(ctx)
//	_ = drain.Wait(ctx) // WebSocket handlers finish their close
//
// Start closes the ShutdownSignal of every request context derived from
// Context; Wait waits for the handlers that called HoldDrain.
type Drain struct {
	signal    chan struct{}
	startOnce sync.Once

	mu      sync.Mutex
	held    int
	waiters []chan struct{}
}

// NewDrain returns a Drain that has not started.
func NewDrain() *Drain {
	return &Drain{signal: make(chan struct{})}
}

// Context returns a copy of parent that carries the drain: its
// ShutdownSignal closes on Start, and HoldDrain registers with d. Return it
// from http.Server.BaseContext.
func (d *Drain) Context(parent context.Context) context.Context {
	return context.WithValue(ContextWithShutdownSignal(parent, d.signal), ctxKeyDrain{}, d)
}

// Start starts the drain: every ShutdownSignal from Context closes. It is
// safe to call more than once, so it can be passed to
// http.Server.RegisterOnShutdown even if Shutdown may be called twice.
func (d *Drain) Start() {
	d.startOnce.Do(func() { close(d.signal) })
}

// Wait blocks until every handler that called HoldDrain has released it, or
// ctx is done, and then returns ctx.Err(). Call it after
// http.Server.Shutdown, which has stopped new requests from arriving.
func (d *Drain) Wait(ctx context.Context) error {
	d.mu.Lock()
	if d.held == 0 {
		d.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	d.waiters = append(d.waiters, ch)
	d.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Held reports how many handlers currently hold the drain.
func (d *Drain) Held() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.held
}

func (d *Drain) hold() {
	d.mu.Lock()
	d.held++
	d.mu.Unlock()
}

func (d *Drain) release() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.held--
	if d.held == 0 {
		for _, ch := range d.waiters {
			close(ch)
		}
		d.waiters = nil
	}
}
