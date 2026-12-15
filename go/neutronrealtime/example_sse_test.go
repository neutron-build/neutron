package neutronrealtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/neutron-build/neutron/go/neutronrealtime"
)

// chatMessage is this application's wire format. The hub never looks inside
// it: Publish hands the message's position to the encode callback, and the
// application decides where it goes.
type chatMessage struct {
	ID   string `json:"id"` // the hub Cursor, "epoch:seq"
	Text string `json:"text"`
}

// postMessage publishes text to room at the room's next position.
func postMessage(hub *neutronrealtime.Hub, room, text string) neutronrealtime.Cursor {
	return hub.Publish(room, func(pos neutronrealtime.Cursor) []byte {
		b, _ := json.Marshal(chatMessage{ID: pos.String(), Text: text})
		return b
	})
}

// roomEvents streams a hub room as Server-Sent Events that resume where the
// client left off. Each event's ID is its hub Cursor, "epoch:seq", so a
// reconnecting browser sends the last one back as Last-Event-ID, and
// SubscribeFrom replays what it missed with no gap and no duplicate. When the
// hub cannot prove the replay is complete (the messages left the history
// ring, or the ID comes from before a restart, from another replica or from
// before the room was dropped, so its epoch differs), the client gets an
// "event: reset" and should reload its state.
func roomEvents(hub *neutronrealtime.Hub, room string) func(ctx context.Context, s *neutronrealtime.SSEStream) error {
	var conns atomic.Uint64
	return func(ctx context.Context, s *neutronrealtime.SSEStream) error {
		// A missing header is a first connection: the zero Cursor. A
		// malformed one cannot be placed in the room's history, so the
		// client is told to reset.
		after, err := neutronrealtime.ParseCursor(s.LastEventID())
		malformed := err != nil

		c := neutronrealtime.NewConn(fmt.Sprintf("sse-%d", conns.Add(1)), 64)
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
			case <-ctx.Done():
				return nil
			case data, ok := <-c.Send:
				if !ok {
					return nil
				}
				if c.Dropped() > 0 {
					// This client fell behind and the hub dropped messages for
					// it. End the stream: the browser reconnects with its
					// Last-Event-ID and the gap is replayed from history.
					return nil
				}
				var m chatMessage
				if err := json.Unmarshal(data, &m); err != nil {
					return err
				}
				if err := send(m.ID, data); err != nil {
					return err
				}
			}
		}
	}
}

// A chat room whose event stream survives reconnects, built from Hub history
// and NewSSEHandler.
func Example_resumableSSE() {
	hub := neutronrealtime.NewHub(neutronrealtime.WithHistory(256))

	mux := http.NewServeMux()
	mux.Handle("GET /rooms/lobby/events",
		neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{}, roomEvents(hub, "lobby")))
	mux.HandleFunc("POST /rooms/lobby/messages", func(w http.ResponseWriter, r *http.Request) {
		text, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		postMessage(hub, "lobby", string(text))
		w.WriteHeader(http.StatusNoContent)
	})

	// Serve mux with neutron.App or an http.Server.
	_ = mux
}
