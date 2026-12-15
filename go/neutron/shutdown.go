package neutron

import "context"

type ctxKeyShutdown struct{}

// ShutdownSignal returns a channel that is closed when the server starts its
// graceful drain. Outside App.Run (or a server wired with
// ContextWithShutdownSignal) it returns nil, which never fires in a select.
//
// http.Server.Shutdown waits for in-flight requests but does not cancel
// their contexts, and it does not track hijacked connections. A response
// that only ends when its client leaves (an SSE stream, a long poll, a
// WebSocket) would therefore hold the drain until ShutdownTimeout and then
// be cut by Close. Such handlers select on this channel and end on their
// own: an SSE stream returns so the client reconnects to a live instance, a
// WebSocket closes with status 1001 (going away). Ordinary requests ignore
// it and drain normally.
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
// App.Run wires this itself. It is for applications that run their own
// http.Server around App.Handler(): return it from BaseContext and close ch
// from RegisterOnShutdown, so the streaming handlers end when the drain
// starts:
//
//	draining := make(chan struct{})
//	srv := &http.Server{
//		Handler: app.Handler(),
//		BaseContext: func(net.Listener) context.Context {
//			return neutron.ContextWithShutdownSignal(context.Background(), draining)
//		},
//	}
//	srv.RegisterOnShutdown(func() { close(draining) })
func ContextWithShutdownSignal(ctx context.Context, ch <-chan struct{}) context.Context {
	return context.WithValue(ctx, ctxKeyShutdown{}, ch)
}
