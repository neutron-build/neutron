package neutronrealtime

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/neutron-build/neutron/go/neutron"
)

// WebSocketConn abstracts a WebSocket connection. The neutronrealtime/coderws
// package implements it with github.com/coder/websocket; implement it
// yourself to use another library (gorilla/websocket, ...). A connection
// may also implement Pinger and StatusCloser.
type WebSocketConn interface {
	// ReadMessage blocks until a message is received or the connection closes.
	// Returns the message bytes and any error (io.EOF on close). It should
	// return when ctx is done; an adapter that cannot (gorilla/websocket's
	// ReadMessage takes no context) must return once Close is called, which
	// the handler does whenever it ends the connection.
	ReadMessage(ctx context.Context) ([]byte, error)

	// WriteMessage sends a message on the WebSocket.
	WriteMessage(ctx context.Context, msg []byte) error

	// Close closes the WebSocket connection. It may be called more than
	// once, and while ReadMessage is running on another goroutine.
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

// Pinger is optionally implemented by a WebSocketConn that can send a
// protocol-level ping and wait for the pong. NewWebSocketHandler pings such
// connections every WebSocketOptions.PingInterval and closes one that does
// not answer within WriteTimeout. Ping is called while ReadMessage is
// running on another goroutine, as libraries that read the pong in their
// reader (coder/websocket) require.
type Pinger interface {
	Ping(ctx context.Context) error
}

// StatusCloser is optionally implemented by a WebSocketConn that can close
// with a WebSocket status code and reason (RFC 6455 §7.4). The handler uses
// it to send CloseGoingAway on shutdown and ClosePolicyViolation when
// OnConnect or OnMessage refuses the client; a connection without it is
// closed with Close. It may be called while ReadMessage is running on
// another goroutine, and it is never called concurrently with WriteMessage
// or Ping. A reason longer than the 123 bytes a close frame allows is
// truncated by the handler first.
type StatusCloser interface {
	CloseWithStatus(code int, reason string) error
}

// WebSocket close status codes sent by the handlers in this package.
const (
	// CloseGoingAway (1001) is sent when the server starts its graceful
	// drain (see neutron.ShutdownSignal). Clients should reconnect.
	CloseGoingAway = 1001
	// ClosePolicyViolation (1008) is sent when OnConnect or OnMessage
	// returns an error.
	ClosePolicyViolation = 1008
)

// WebSocket handler defaults.
const (
	defaultSendBuffer   = 256
	defaultWriteTimeout = 10 * time.Second
	defaultPingInterval = 30 * time.Second
	maxCloseReason      = 123 // bytes; RFC 6455 §5.5: 125-byte payload less the code
)

// WebSocketOptions configures NewWebSocketHandler. Only Upgrader is required.
type WebSocketOptions struct {
	// Upgrader performs the WebSocket handshake. Required. The
	// neutronrealtime/coderws package provides one built on
	// github.com/coder/websocket.
	Upgrader Upgrader

	// Hub registers each connection, so Broadcast and BroadcastAll reach
	// it. Optional; without a Hub the connection is reachable only through
	// the *Conn passed to the callbacks, and Room must be nil.
	Hub *Hub

	// Room chooses the room to join for this request, for example from a
	// path value or a session. It runs before the upgrade, so it can refuse
	// the request: return a *neutron.AppError (neutron.ErrForbidden, ...)
	// to choose the problem+json status; any other error becomes a 500.
	// An empty room joins none. Optional; requires Hub.
	Room func(r *http.Request) (string, error)

	// TrustedOrigins are browser origins (scheme://host[:port]) allowed to
	// open a connection besides the request's own host. By default, a
	// request with an Origin header is accepted only when the Origin's host
	// equals r.Host; a request without one (a non-browser client) is
	// accepted. An invalid origin panics at construction.
	//
	// neutron.CrossOrigin does not cover WebSocket upgrades, which are GET
	// requests, so this check is the cross-site WebSocket hijacking defence.
	TrustedOrigins []string

	// SendBuffer is the capacity of each connection's Send queue. When it
	// is full, broadcasts and TrySend drop the message for that connection
	// (counted in Conn.Dropped) rather than wait for a slow client.
	// Default 256.
	SendBuffer int

	// WriteTimeout bounds each write and each ping. A client that stops
	// reading is disconnected after it. Default 10s.
	WriteTimeout time.Duration

	// PingInterval is how often a connection implementing Pinger is pinged.
	// Default 30s; a negative value disables pings.
	PingInterval time.Duration

	// OnConnect runs once the connection is upgraded and registered with
	// Hub, before it joins Room. An error closes the connection with
	// ClosePolicyViolation, and OnClose is not called.
	OnConnect func(r *http.Request, c *Conn) error

	// OnMessage receives every message from the client, in order, on the
	// connection's read goroutine: the next message is not read until it
	// returns. It gets the upgrade request, so it can re-check
	// authorisation per message. Reply with c.TrySend, with c.SendControl
	// for a reply that must not be dropped, or fan out through the Hub. An
	// error closes the connection with ClosePolicyViolation, after writing
	// what is already queued (so a reply sent before returning the error
	// arrives ahead of the close frame); the detail of a *neutron.AppError
	// is sent as the close reason, any other error's text is not. Nil
	// discards inbound messages.
	OnMessage func(r *http.Request, c *Conn, msg []byte) error

	// OnClose runs once the connection has ended and been unregistered
	// from Hub, for every connection whose OnConnect succeeded. TrySend on
	// c reports false by then.
	OnClose func(r *http.Request, c *Conn)
}

// NewWebSocketHandler returns an http.Handler that upgrades each request to
// a WebSocket and routes the client's messages to opts.OnMessage. Unlike
// WebSocketHandler it never relays inbound messages to other clients;
// outbound traffic is whatever the application sends through the Hub or
// Conn.TrySend.
//
// For each request the handler:
//
//   - refuses a cross-origin request with 403 problem+json before the
//     Upgrader runs (see TrustedOrigins);
//   - resolves Room, refusing the request if it fails;
//   - stops any enclosing neutron.Timeout (neutron.StopTimeout), because
//     the connection is meant to outlive it;
//   - upgrades, registers with Hub, runs OnConnect, joins the room;
//   - reads messages into OnMessage and writes the control lane
//     (Conn.SendControl), then Send, to the client, each write bounded by
//     WriteTimeout, with pings every PingInterval;
//   - on an OnMessage error or Conn.CloseWith, writes what is already
//     queued, then closes with the requested status code;
//   - closes with CloseGoingAway when the server starts its graceful drain
//     (neutron.ShutdownSignal), so clients reconnect to a live instance,
//     and holds the drain (neutron.HoldDrain) until it has finished, so
//     App.Run does not return while it is still closing.
//
// It returns, unregistering the connection, running OnClose and closing the
// socket, as soon as the client disconnects or any of the above ends the
// connection. Upgrade-time authentication belongs in route middleware.
//
// It panics if Upgrader is nil, if Room is set without Hub, if SendBuffer
// or WriteTimeout is negative, or if a TrustedOrigins entry is invalid.
func NewWebSocketHandler(opts WebSocketOptions) http.Handler {
	if opts.Upgrader == nil {
		panic("neutronrealtime: WebSocketOptions.Upgrader is required")
	}
	if opts.Room != nil && opts.Hub == nil {
		panic("neutronrealtime: WebSocketOptions.Room requires a Hub")
	}
	if opts.SendBuffer < 0 {
		panic(fmt.Sprintf("neutronrealtime: negative WebSocketOptions.SendBuffer %d", opts.SendBuffer))
	}
	if opts.WriteTimeout < 0 {
		panic(fmt.Sprintf("neutronrealtime: negative WebSocketOptions.WriteTimeout %v", opts.WriteTimeout))
	}
	return newWebSocketHandler(opts)
}

// WebSocketHandler returns an http.Handler that upgrades HTTP connections to
// WebSocket using the provided Upgrader, and registers them with the Hub.
// Messages received from the client are broadcast to all hub connections,
// including the sender: this is a chat-style relay. For control traffic
// (commands, signalling) that must reach application code and not other
// clients, use NewWebSocketHandler.
//
// It is NewWebSocketHandler with defaults and an OnMessage that calls
// hub.BroadcastAll: the same Origin check, write deadlines, pings, and close
// on graceful shutdown.
func WebSocketHandler(hub *Hub, upgrader Upgrader) http.Handler {
	return newWebSocketHandler(WebSocketOptions{
		Upgrader: upgrader,
		Hub:      hub,
		OnMessage: func(_ *http.Request, _ *Conn, msg []byte) error {
			hub.BroadcastAll(msg)
			return nil
		},
	})
}

// WebSocketHandlerWithRoom returns an http.Handler that upgrades HTTP connections
// to WebSocket and auto-subscribes them to the given room. Messages received
// from the client are broadcast to that room, including the sender; see
// NewWebSocketHandler for control traffic and for choosing the room per
// request.
//
// Origin check, connection lifetime and write deadlines are as for
// WebSocketHandler.
func WebSocketHandlerWithRoom(hub *Hub, room string, upgrader Upgrader) http.Handler {
	return newWebSocketHandler(WebSocketOptions{
		Upgrader: upgrader,
		Hub:      hub,
		Room:     func(*http.Request) (string, error) { return room, nil },
		OnMessage: func(_ *http.Request, _ *Conn, msg []byte) error {
			hub.Broadcast(room, msg)
			return nil
		},
	})
}

// wsHandler is the handler behind every constructor in this file.
type wsHandler struct {
	opts    WebSocketOptions
	hub     *Hub
	trusted map[string]bool // lower-cased scheme://host[:port]
}

// newWebSocketHandler applies defaults without the constructor's checks, so
// the older constructors keep accepting a nil Upgrader at construction (a
// request then fails with a problem response).
func newWebSocketHandler(opts WebSocketOptions) *wsHandler {
	if opts.SendBuffer <= 0 {
		opts.SendBuffer = defaultSendBuffer
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = defaultWriteTimeout
	}
	if opts.PingInterval == 0 {
		opts.PingInterval = defaultPingInterval
	}
	h := &wsHandler{opts: opts, hub: opts.Hub}
	if h.hub == nil {
		// A private hub gives the connection the same close semantics
		// (TrySend reports false after the handler returns); nothing else
		// can reach it.
		h.hub = NewHub()
	}
	for _, o := range opts.TrustedOrigins {
		key, err := normalizeOrigin(o)
		if err != nil {
			panic(fmt.Errorf("neutronrealtime: invalid WebSocket trusted origin %q: %w", o, err))
		}
		if h.trusted == nil {
			h.trusted = make(map[string]bool)
		}
		h.trusted[key] = true
	}
	return h
}

// normalizeOrigin validates an origin of the form scheme://host[:port] and
// returns it lower-cased.
func normalizeOrigin(origin string) (string, error) {
	u, err := url.Parse(origin)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" || u.Host == "" {
		return "", errors.New("want scheme://host[:port]")
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("an origin has no user, path, query or fragment")
	}
	return strings.ToLower(u.Scheme + "://" + u.Host), nil
}

// originAllowed reports whether a browser on the request's Origin may open
// this connection. No Origin header means a non-browser client.
func (h *wsHandler) originAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	return h.trusted[strings.ToLower(u.Scheme+"://"+u.Host)]
}

// wsClose is a close the reader asks the writer to perform.
type wsClose struct {
	code   int
	reason string
}

func (h *wsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.originAllowed(r) {
		neutron.WriteError(w, r, neutron.ErrForbidden("Origin not allowed"))
		return
	}
	var room string
	if h.opts.Room != nil {
		var err error
		if room, err = h.opts.Room(r); err != nil {
			neutron.WriteError(w, r, err)
			return
		}
	}
	if h.opts.Upgrader == nil {
		neutron.WriteError(w, r, neutron.ErrInternal("WebSocket upgrader is not configured"))
		return
	}
	// The connection is meant to outlive any request Timeout.
	neutron.StopTimeout(r.Context())
	// http.Server.Shutdown stops tracking the request once it is hijacked:
	// hold the drain until the close frame is sent and OnClose has run.
	// Registered first, so it is released last.
	defer neutron.HoldDrain(r.Context())()

	tw := &responseTracker{ResponseWriter: w}
	ws, err := h.opts.Upgrader(tw, r)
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

	conn := NewConn(generateConnID(), h.opts.SendBuffer)
	h.hub.Register(conn)
	defer h.hub.Unregister(conn) // also leaves every room; idempotent

	if h.opts.OnConnect != nil {
		if err := h.opts.OnConnect(r, conn); err != nil {
			h.hub.Unregister(conn)
			closeWith(ws, ClosePolicyViolation, closeReason(err, "connection rejected"))
			return
		}
	}
	if room != "" {
		h.hub.Subscribe(room, conn)
	}
	if h.opts.OnClose != nil {
		defer h.opts.OnClose(r, conn) // runs after the Unregister below
	}

	// The connection's lifetime: cancelled when the read loop ends, which
	// stops the writer even if no message ever arrives on conn.Send, and
	// when the writer ends, which unblocks a context-aware ReadMessage.
	ctx, cancel := context.WithCancel(r.Context())
	closeReq := make(chan wsClose, 1)
	writerDone := make(chan struct{})
	go h.writeLoop(ctx, cancel, ws, conn, neutron.ShutdownSignal(r.Context()), closeReq, writerDone)
	defer func() {
		// Also on a panic in OnMessage: stop the writer before the
		// socket is closed.
		cancel()
		<-writerDone
		h.hub.Unregister(conn)
	}()

	for {
		msg, err := ws.ReadMessage(ctx)
		if err != nil {
			return
		}
		if h.opts.OnMessage == nil {
			continue
		}
		if err := h.opts.OnMessage(r, conn, msg); err != nil {
			// The writer owns every write, the close frame included.
			// Leave ctx alone so it is not cut short: it ends the
			// connection itself, then the deferred cancel is a no-op.
			closeReq <- wsClose{ClosePolicyViolation, closeReason(err, "message rejected")}
			<-writerDone
			return
		}
	}
}

// writeLoop is the connection's only writer: queued messages (the control
// lane before Send), pings, and the close frame. It ends the connection when it returns, for whatever reason:
// it cancels ctx, which unblocks a context-aware ReadMessage, and closes the
// socket, which unblocks one that ignores ctx (a gorilla-style adapter).
// Without the close, a failed write or ping, or a request context that ends
// first, left such a reader blocked for good, and with it the handler, the
// socket and the hub entry.
func (h *wsHandler) writeLoop(ctx context.Context, cancel context.CancelFunc, ws WebSocketConn, conn *Conn,
	shutdown <-chan struct{}, closeReq <-chan wsClose, done chan<- struct{}) {
	defer close(done)
	defer cancel()
	defer ws.Close() // after a close handshake, a no-op for coderws

	var ping <-chan time.Time
	pinger, canPing := ws.(Pinger)
	if canPing && h.opts.PingInterval > 0 {
		t := time.NewTicker(h.opts.PingInterval)
		defer t.Stop()
		ping = t.C
	}
	timeout := h.opts.WriteTimeout
	control, appClose, _ := conn.lanes()

	write := func(msg []byte) error {
		wctx, wcancel := context.WithTimeout(ctx, timeout)
		defer wcancel()
		return ws.WriteMessage(wctx, msg)
	}

	for {
		// The control lane goes first: SendControl replies must not wait
		// behind a full Send buffer.
		select {
		case msg := <-control:
			if write(msg) != nil {
				return
			}
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-shutdown:
			closeWith(ws, CloseGoingAway, "server shutting down")
			return
		case c := <-closeReq:
			h.flush(ctx, ws, conn, control)
			closeWith(ws, c.code, c.reason)
			return
		case c := <-appClose:
			h.flush(ctx, ws, conn, control)
			closeWith(ws, c.code, c.reason)
			return
		case <-ping:
			pctx, pcancel := context.WithTimeout(ctx, timeout)
			err := pinger.Ping(pctx)
			pcancel()
			if err != nil {
				return
			}
		case msg := <-control:
			if write(msg) != nil {
				return
			}
		case msg, ok := <-conn.Send:
			if !ok {
				return
			}
			if write(msg) != nil {
				return
			}
		}
	}
}

// flush writes what is queued when a close is requested, control lane
// first, so a reply queued just before the close (an acknowledgement, the
// reason for a refusal) reaches the client ahead of the close frame. It
// writes only what was queued when it started, and stops when the total
// time exceeds WriteTimeout or a write fails.
func (h *wsHandler) flush(ctx context.Context, ws WebSocketConn, conn *Conn, control <-chan []byte) {
	fctx, cancel := context.WithTimeout(ctx, h.opts.WriteTimeout)
	defer cancel()
	nControl, nSend := len(control), len(conn.Send)
	drain := func(ch <-chan []byte, n int) bool {
		for ; n > 0; n-- {
			select {
			case msg, ok := <-ch:
				if !ok || ws.WriteMessage(fctx, msg) != nil {
					return false
				}
			default:
				return true
			}
		}
		return true
	}
	if drain(control, nControl) {
		drain(conn.Send, nSend)
	}
}

// closeWith closes ws with a status code if it supports one, else plainly.
func closeWith(ws WebSocketConn, code int, reason string) {
	if sc, ok := ws.(StatusCloser); ok {
		_ = sc.CloseWithStatus(code, truncateReason(reason))
		return
	}
	_ = ws.Close()
}

// closeReason is the close reason sent for err: an AppError's detail, which
// the application wrote for the client, or fallback.
func closeReason(err error, fallback string) string {
	var appErr *neutron.AppError
	if errors.As(err, &appErr) && appErr.Detail != "" {
		return appErr.Detail
	}
	return fallback
}

// truncateReason cuts reason to fit a close frame without splitting a rune.
func truncateReason(reason string) string {
	if len(reason) <= maxCloseReason {
		return reason
	}
	cut := maxCloseReason
	for cut > 0 && !utf8.RuneStart(reason[cut]) {
		cut--
	}
	return reason[:cut]
}

func generateConnID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("conn-%p", &b)
	}
	return hex.EncodeToString(b)
}
