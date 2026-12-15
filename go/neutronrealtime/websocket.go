package neutronrealtime

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/neutron-build/neutron/go/neutron"
)

// WebSocketConn abstracts a WebSocket connection. Implement this interface
// using your preferred WebSocket library (e.g., nhooyr.io/websocket,
// gorilla/websocket, golang.org/x/net/websocket).
type WebSocketConn interface {
	// ReadMessage blocks until a message is received or the connection closes.
	// Returns the message bytes and any error (io.EOF on close).
	ReadMessage(ctx context.Context) ([]byte, error)

	// WriteMessage sends a message on the WebSocket.
	WriteMessage(ctx context.Context, msg []byte) error

	// Close closes the WebSocket connection.
	Close() error
}

// Upgrader is a function that upgrades an HTTP request to a WebSocket connection.
// Implement this using your preferred WebSocket library.
//
// Failure-response contract: the widely used implementations (gorilla/websocket's
// Upgrader.Upgrade, nhooyr.io/websocket's Accept) write an HTTP error response
// to w before returning a non-nil error, and that is the contract this package
// assumes. The handler will not write a second response over one the Upgrader
// already sent. An Upgrader that returns an error without having written
// anything gets an RFC 7807 400 problem+json response written on its behalf.
type Upgrader func(w http.ResponseWriter, r *http.Request) (WebSocketConn, error)

// responseTracker wraps the ResponseWriter handed to an Upgrader and records
// whether the upgrader committed the response — wrote to it or hijacked the
// connection — so the handler can avoid writing a second response over one
// that was already sent (the net/http server logs "superfluous
// response.WriteHeader call" and appends the bytes to the flushed body).
//
// It forwards Flusher and Hijacker rather than hiding them: an upgrader that
// cannot hijack cannot upgrade.
type responseTracker struct {
	http.ResponseWriter
	wrote    bool
	hijacked bool
}

func (t *responseTracker) WriteHeader(code int) {
	t.wrote = true
	t.ResponseWriter.WriteHeader(code)
}

func (t *responseTracker) Write(b []byte) (int, error) {
	t.wrote = true
	return t.ResponseWriter.Write(b)
}

func (t *responseTracker) Flush() {
	t.wrote = true
	if f, ok := t.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (t *responseTracker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := t.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("neutronrealtime: underlying ResponseWriter does not support Hijack")
	}
	t.wrote = true
	t.hijacked = true
	return h.Hijack()
}

// Unwrap exposes the underlying writer to http.ResponseController and to
// interface probes that walk Unwrap chains.
func (t *responseTracker) Unwrap() http.ResponseWriter { return t.ResponseWriter }

// wsWriteTimeout bounds each write to a WebSocket client, so a client that
// stops reading cannot hold the writer goroutine (and its socket) forever.
const wsWriteTimeout = 10 * time.Second

// WebSocketHandler returns an http.Handler that upgrades HTTP connections to
// WebSocket using the provided Upgrader, and registers them with the Hub.
// Messages received from the client are broadcast to all hub connections,
// including the sender: this is a chat-style relay. For control traffic
// (commands, signalling) that must reach application code and not other
// clients, build the handler on Hub, NewConn and your Upgrader directly.
//
// The handler validates the Origin header against the request Host to prevent
// cross-origin WebSocket hijacking. It returns, unregistering the connection
// and closing the socket, as soon as reading from the client fails (the
// client closed or went away), and each write to the client is bounded by a
// 10s deadline.
func WebSocketHandler(hub *Hub, upgrader Upgrader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveWebSocket(w, r, hub, upgrader, func(*Conn) {}, hub.BroadcastAll)
	})
}

// WebSocketHandlerWithRoom returns an http.Handler that upgrades HTTP connections
// to WebSocket and auto-subscribes them to the given room. Messages received
// from the client are broadcast to that room, including the sender; see
// WebSocketHandler for control traffic.
//
// The handler validates the Origin header against the request Host to prevent
// cross-origin WebSocket hijacking. Connection lifetime and write deadlines
// are as for WebSocketHandler.
func WebSocketHandlerWithRoom(hub *Hub, room string, upgrader Upgrader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveWebSocket(w, r, hub, upgrader,
			func(c *Conn) { hub.Subscribe(room, c) },
			func(msg []byte) { hub.Broadcast(room, msg) })
	})
}

// serveWebSocket checks Origin, upgrades, registers the connection with hub
// (join adds any room subscriptions), relays each inbound message, and tears
// everything down once the client's read side ends.
func serveWebSocket(w http.ResponseWriter, r *http.Request, hub *Hub, upgrader Upgrader, join func(*Conn), relay func([]byte)) {
	// Validate Origin header to prevent cross-origin WebSocket hijacking
	if origin := r.Header.Get("Origin"); origin != "" {
		originURL, err := url.Parse(origin)
		if err != nil || originURL.Host != r.Host {
			neutron.WriteError(w, r, neutron.ErrForbidden("Origin not allowed"))
			return
		}
	}

	tw := &responseTracker{ResponseWriter: w}
	ws, err := upgrader(tw, r)
	if err != nil {
		// The upgrader owns the failure response (see the Upgrader
		// contract). Writing here too would emit a second response over
		// one already sent; only answer if nothing was written.
		if !tw.wrote {
			neutron.WriteError(w, r, neutron.ErrBadRequest(fmt.Sprintf("WebSocket upgrade failed: %v", err)))
		}
		return
	}
	defer ws.Close()

	conn := NewConn(generateConnID(), 256)
	hub.Register(conn)
	join(conn)

	// The connection's lifetime: cancelled when the read loop ends, which
	// stops the writer even if no message ever arrives on conn.Send, and
	// when a write fails, which unblocks a context-aware ReadMessage.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-conn.Send:
				if !ok {
					return
				}
				wctx, wcancel := context.WithTimeout(ctx, wsWriteTimeout)
				err := ws.WriteMessage(wctx, msg)
				wcancel()
				if err != nil {
					return
				}
			}
		}
	}()

	for {
		msg, err := ws.ReadMessage(ctx)
		if err != nil {
			break
		}
		relay(msg)
	}

	cancel()
	hub.Unregister(conn) // also leaves every room
	<-writerDone
}

func generateConnID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("conn-%p", &b)
	}
	return hex.EncodeToString(b)
}
