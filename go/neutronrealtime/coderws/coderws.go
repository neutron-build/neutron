// Package coderws adapts github.com/coder/websocket to neutronrealtime's
// Upgrader, so NewWebSocketHandler (and the older constructors) can serve
// real WebSocket connections:
//
//	h := neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
//		Upgrader:  coderws.Upgrader(coderws.Options{}),
//		Hub:       hub,
//		OnMessage: onMessage,
//	})
//
// It is a separate package so that neutronrealtime itself links no
// WebSocket library; only programs that import coderws depend on
// github.com/coder/websocket.
package coderws

import (
	"context"
	"net/http"

	"github.com/coder/websocket"

	"github.com/neutron-build/neutron/go/neutronrealtime"
)

// DefaultReadLimit is the largest message a client may send when
// Options.ReadLimit is zero.
const DefaultReadLimit = 64 << 10 // 64 KiB

// Options configures Upgrader. The zero value is ready to use.
type Options struct {
	// ReadLimit is the largest message, in bytes, accepted from a client.
	// A larger one closes the connection with status 1009 (message too
	// big). Zero means DefaultReadLimit; a negative value removes the
	// limit.
	ReadLimit int64

	// Subprotocols are the subprotocols the server can speak, in order of
	// preference. The empty subprotocol is always accepted, as RFC 6455
	// requires.
	Subprotocols []string

	// CompressionMode selects permessage-deflate. Default
	// websocket.CompressionDisabled.
	CompressionMode websocket.CompressionMode

	// MessageType is the frame type used for every message sent to the
	// client. Default websocket.MessageText, which a browser delivers as a
	// string and which must be valid UTF-8; use websocket.MessageBinary
	// for binary protocols.
	MessageType websocket.MessageType
}

// Upgrader returns a neutronrealtime.Upgrader that accepts the handshake
// with websocket.Accept. On a failed handshake Accept writes the HTTP error
// response itself, as the Upgrader contract expects.
//
// It turns off coder/websocket's own Origin verification
// (InsecureSkipVerify), because the neutronrealtime handlers check Origin
// before they call the Upgrader, with TrustedOrigins for exceptions. Call it
// only from those handlers: used on its own it accepts any origin.
//
// The connection it returns implements neutronrealtime.Pinger and
// neutronrealtime.StatusCloser, so the handler pings it and closes it with
// a status code.
func Upgrader(opts Options) neutronrealtime.Upgrader {
	readLimit := opts.ReadLimit
	switch {
	case readLimit == 0:
		readLimit = DefaultReadLimit
	case readLimit < 0:
		readLimit = -1 // coder/websocket's "no limit"
	}
	msgType := opts.MessageType
	if msgType == 0 {
		msgType = websocket.MessageText
	}
	accept := &websocket.AcceptOptions{
		Subprotocols:       opts.Subprotocols,
		InsecureSkipVerify: true, // Origin is checked by the neutronrealtime handler.
		CompressionMode:    opts.CompressionMode,
	}
	return func(w http.ResponseWriter, r *http.Request) (neutronrealtime.WebSocketConn, error) {
		c, err := websocket.Accept(w, r, accept)
		if err != nil {
			return nil, err
		}
		c.SetReadLimit(readLimit)
		return &conn{c: c, msgType: msgType}, nil
	}
}

// conn implements neutronrealtime.WebSocketConn, Pinger and StatusCloser.
type conn struct {
	c       *websocket.Conn
	msgType websocket.MessageType
}

// ReadMessage returns the next data message. Cancelling ctx closes the
// connection, as coder/websocket does for any read.
func (a *conn) ReadMessage(ctx context.Context) ([]byte, error) {
	_, msg, err := a.c.Read(ctx)
	return msg, err
}

func (a *conn) WriteMessage(ctx context.Context, msg []byte) error {
	return a.c.Write(ctx, a.msgType, msg)
}

// Ping sends a ping and waits for the pong, which the concurrent
// ReadMessage receives.
func (a *conn) Ping(ctx context.Context) error { return a.c.Ping(ctx) }

// CloseWithStatus performs the close handshake with code and reason.
func (a *conn) CloseWithStatus(code int, reason string) error {
	return a.c.Close(websocket.StatusCode(code), reason)
}

// Close closes the connection without a handshake. After CloseWithStatus it
// is a no-op.
func (a *conn) Close() error { return a.c.CloseNow() }
