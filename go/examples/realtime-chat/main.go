// Example: Real-time Chat with Neutron
//
// Demonstrates:
//   - A Hub with history: every message gets a per-room sequence number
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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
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
// message plus the sequence number the Hub gave it in its room.
type chatEvent struct {
	Seq uint64 `json:"seq"`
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
					hub.Publish(m.Room, func(seq uint64) []byte {
						b, _ := json.Marshal(chatEvent{Seq: seq, Message: m})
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
	instance := newInstanceID()
	app.Router().HandleFunc("GET /rooms/{room}/events", func(w http.ResponseWriter, r *http.Request) {
		neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{},
			roomEvents(hub, instance, r.PathValue("room"))).ServeHTTP(w, r)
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
// Sequence numbers belong to one process's Hub, so each event ID is
// "<instance>-<seq>". A client that reconnects to the same instance resumes
// from its seq with no gap and no duplicate (SubscribeFrom). A client whose ID
// came from another instance, or whose messages have left the history ring,
// gets "event: reset" and reloads the room with GET /api/rooms/{room}/messages.
func roomEvents(hub *neutronrealtime.Hub, instance, room string) func(ctx context.Context, s *neutronrealtime.SSEStream) error {
	return func(ctx context.Context, s *neutronrealtime.SSEStream) error {
		after, sameInstance := parseEventID(s.LastEventID(), instance)
		if !sameInstance {
			// The number means nothing here. A value beyond any seq makes
			// SubscribeFrom report an incomplete replay without replaying.
			after = ^uint64(0)
		}

		c := neutronrealtime.NewConn(fmt.Sprintf("sse-%d", sseConns.Add(1)), 64)
		hub.Register(c)
		defer hub.Unregister(c)

		replay, complete := hub.SubscribeFrom(room, c, after)
		if !complete {
			if err := s.Send(neutronrealtime.Event{Name: "reset"}); err != nil {
				return err
			}
		}
		send := func(seq uint64, data []byte) error {
			return s.Send(neutronrealtime.Event{
				ID:   instance + "-" + strconv.FormatUint(seq, 10),
				Name: "message",
				Data: data,
			})
		}
		for _, m := range replay {
			if err := send(m.Seq, m.Data); err != nil {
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
					Seq uint64 `json:"seq"`
				}
				if err := json.Unmarshal(data, &ev); err != nil {
					return err
				}
				if err := send(ev.Seq, data); err != nil {
					return err
				}
			}
		}
	}
}

var sseConns atomic.Uint64

// parseEventID splits "<instance>-<seq>". A missing ID is a first connection
// (seq 0 on this instance). An ID from another instance, or one that does not
// parse, reports sameInstance false and is not trusted.
func parseEventID(id, instance string) (seq uint64, sameInstance bool) {
	if id == "" {
		return 0, true
	}
	prefix, num, ok := strings.Cut(id, "-")
	if !ok || prefix != instance {
		return 0, false
	}
	seq, err := strconv.ParseUint(num, 10, 64)
	if err != nil {
		return 0, false
	}
	return seq, true
}

func newInstanceID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
