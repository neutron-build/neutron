// Example: Real-time Chat with Neutron
//
// Demonstrates:
//   - A Hub with history: every message gets a per-room position (a
//     Cursor: the room's epoch and a sequence number)
//   - A WebSocket endpoint (NewWebSocketHandler + coderws) that joins the
//     room named in the path
//   - A resumable Server-Sent Events stream (NewSSEHandler): a browser that
//     reconnects with Last-Event-ID gets what it missed from the Hub history
//   - Nucleus LISTEN/NOTIFY as the source of every message, so several
//     instances behind a load balancer all deliver every message
//   - JWT authentication and CrossOrigin forgery protection for the API
//
// Run:
//
//	JWT_SECRET=mysecret DATABASE_URL=postgres://localhost:5432/chat go run .
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"

	"github.com/neutron-build/neutron/go/neutron"
	"github.com/neutron-build/neutron/go/neutronauth"
	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/neutronrealtime/coderws"
	"github.com/neutron-build/neutron/go/nucleus"
)

type Message struct {
	ID   int64  `json:"id" db:"id"`
	Room string `json:"room" db:"room"`
	User string `json:"user" db:"user_name"`
	Body string `json:"body" db:"body"`
}

// chatEvent is the wire format sent to WebSocket and SSE clients: the
// message plus the position the Hub gave it in its room, "epoch:seq".
type chatEvent struct {
	Cursor string `json:"cursor"`
	Message
}

type SendMessageInput struct {
	Room string `json:"room" validate:"required"`
	Body string `json:"body" validate:"required,min=1,max=1000"`
}

// notifyChannel carries every chat message as JSON. LISTEN takes no
// wildcard, so one channel serves all rooms and the payload names the room.
const notifyChannel = "chat"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	jwtSecret := os.Getenv("JWT_SECRET")
	if jwtSecret == "" {
		jwtSecret = "dev-secret-change-me"
	}

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://localhost:5432/chat"
	}

	db, err := nucleus.Connect(context.Background(), dbURL)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}

	// Keep the last 256 messages of every room, so a reconnecting client can
	// be sent what it missed. Rooms with history live until DropRoom; an app
	// with many short-lived rooms would drop them when they close.
	hub := neutronrealtime.NewHub(neutronrealtime.WithHistory(256))

	// Every instance, this one included, learns about messages from NOTIFY
	// and publishes them to its own Hub. nucleusbridge.ToHub does the same
	// with Hub.Broadcast, which is unsequenced; this loop uses Publish so
	// that messages are numbered and recorded for resume.
	listenCtx, stopListening := context.WithCancel(context.Background())
	listener := neutron.LifecycleHook{
		Name: "chat-listener",
		OnStart: func(context.Context) error {
			go func() {
				err := db.Listen(listenCtx, notifyChannel, func(n nucleus.Notification) {
					var m Message
					if err := json.Unmarshal([]byte(n.Payload), &m); err != nil {
						logger.Warn("ignoring malformed chat notification", "error", err)
						return
					}
					hub.Publish(m.Room, func(pos neutronrealtime.Cursor) []byte {
						b, _ := json.Marshal(chatEvent{Cursor: pos.String(), Message: m})
						return b
					})
				})
				if err != nil && listenCtx.Err() == nil {
					logger.Error("chat listener stopped", "error", err)
				}
			}()
			return nil
		},
		OnStop: func(context.Context) error {
			stopListening()
			return nil
		},
	}

	app := neutron.New(
		neutron.WithLogger(logger),
		// OnStop hooks run in reverse, so the listener stops before the
		// database closes.
		neutron.WithLifecycle(db.LifecycleHook(), listener),
		neutron.WithMiddleware(neutron.DefaultStack(neutron.DefaultStackConfig{
			Logger: logger,
			// Refuse cross-site POSTs from browsers. It does not cover the
			// WebSocket upgrade (a GET); NewWebSocketHandler checks Origin.
			CrossOrigin: &neutron.CrossOriginOptions{},
		})...),
	)

	// WebSocket: joins the room in the path and receives every message
	// published to it. Messages are sent with POST /api/messages, so
	// anything the client sends is discarded (OnMessage is nil). The
	// connection closes with 1001 when the server starts draining.
	app.Router().Handle("GET /ws/{room}", neutronrealtime.NewWebSocketHandler(neutronrealtime.WebSocketOptions{
		Upgrader: coderws.Upgrader(coderws.Options{}),
		Hub:      hub,
		Room:     func(r *http.Request) (string, error) { return r.PathValue("room"), nil },
	}))

	// Server-Sent Events: the same room as a resumable stream.
	app.Router().HandleFunc("GET /rooms/{room}/events", func(w http.ResponseWriter, r *http.Request) {
		neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{},
			roomEvents(hub, r.PathValue("room"))).ServeHTTP(w, r)
	})

	// Protected API routes
	api := app.Router().Group("/api",
		neutronauth.JWTMiddleware(jwtSecret),
	)

	// Send message: persist it, then NOTIFY. Every instance's listener,
	// including this one's, publishes it to its Hub.
	neutron.Post(api, "/messages", func(ctx context.Context, input SendMessageInput) (Message, error) {
		claims, err := neutronauth.ClaimsFromContext(ctx)
		if err != nil {
			return Message{}, neutron.ErrUnauthorized("missing claims")
		}
		user, _ := claims["sub"].(string)

		msg, err := nucleus.QueryOne[Message](ctx, db.SQL(),
			"INSERT INTO messages (room, user_name, body) VALUES ($1, $2, $3) RETURNING id, room, user_name, body",
			input.Room, user, input.Body)
		if err != nil {
			return Message{}, err
		}

		data, _ := json.Marshal(msg)
		if err := db.Notify(ctx, notifyChannel, string(data)); err != nil {
			logger.Error("chat notify failed", "error", err, "message_id", msg.ID)
		}

		return msg, nil
	}, neutron.WithSummary("Send a chat message"), neutron.WithTags("chat"))

	// Get room history: what a client loads on first connect and after an
	// "event: reset".
	neutron.Get(api, "/rooms/{room}/messages", func(ctx context.Context, input struct {
		Room string `path:"room"`
	}) ([]Message, error) {
		return nucleus.Query[Message](ctx, db.SQL(),
			"SELECT id, room, user_name, body FROM messages WHERE room = $1 ORDER BY id DESC LIMIT 50",
			input.Room)
	}, neutron.WithSummary("Get room message history"), neutron.WithTags("chat"))

	// PORT (platform convention) wins; otherwise Run("") reads NEUTRON_HOST /
	// NEUTRON_PORT and defaults to :8080.
	addr := ""
	if port := os.Getenv("PORT"); port != "" {
		addr = ":" + port
	}
	if err := app.Run(addr); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

// roomEvents streams a room as Server-Sent Events that resume where the
// client left off.
//
// Each event ID is the message's Hub Cursor, "epoch:seq". The epoch is
// random for each incarnation of a room in each process, so a client that
// reconnects to the same instance resumes with no gap and no duplicate
// (SubscribeFrom), while one whose ID came from another instance, from
// before a restart, or whose messages have left the history ring gets
// "event: reset" and reloads the room with GET /api/rooms/{room}/messages.
func roomEvents(hub *neutronrealtime.Hub, room string) func(ctx context.Context, s *neutronrealtime.SSEStream) error {
	return func(ctx context.Context, s *neutronrealtime.SSEStream) error {
		// A missing ID is a first connection; a malformed one cannot be
		// placed in this room's history, so the client resets.
		after, err := neutronrealtime.ParseCursor(s.LastEventID())
		malformed := err != nil

		c := neutronrealtime.NewConn(fmt.Sprintf("sse-%d", sseConns.Add(1)), 64)
		hub.Register(c)
		defer hub.Unregister(c)

		replay, complete := hub.SubscribeFrom(room, c, after)
		if !complete || malformed {
			if err := s.Send(neutronrealtime.Event{Name: "reset"}); err != nil {
				return err
			}
		}
		send := func(id string, data []byte) error {
			return s.Send(neutronrealtime.Event{ID: id, Name: "message", Data: data})
		}
		for _, m := range replay {
			if err := send(m.Cursor().String(), m.Data); err != nil {
				return err
			}
		}
		for {
			select {
			case <-ctx.Done(): // client gone, or the server is draining
				return nil
			case data, ok := <-c.Send:
				if !ok {
					return nil
				}
				if c.Dropped() > 0 {
					// This client fell behind and the hub dropped messages
					// for it. End the stream: the browser reconnects with its
					// Last-Event-ID and the gap is replayed from history.
					return nil
				}
				var ev struct {
					Cursor string `json:"cursor"`
				}
				if err := json.Unmarshal(data, &ev); err != nil {
					return err
				}
				if err := send(ev.Cursor, data); err != nil {
					return err
				}
			}
		}
	}
}

var sseConns atomic.Uint64
