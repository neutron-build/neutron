package neutronrealtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"

	"github.com/neutron-build/neutron/go/neutronrealtime"
)

// chatMessage is this application's wire format. The hub never looks inside
// it: Publish hands the sequence number to the encode callback, and the
// application decides where it goes.
type chatMessage struct {
	Seq  uint64 `json:"seq"`
	Text string `json:"text"`
}

// postMessage publishes text to room under the room's next sequence number.
func postMessage(hub *neutronrealtime.Hub, room, text string) uint64 {
	return hub.Publish(room, func(seq uint64) []byte {
		b, _ := json.Marshal(chatMessage{Seq: seq, Text: text})
		return b
	})
}

// roomEvents streams a hub room as Server-Sent Events that resume where the
// client left off. Each event's ID is its sequence number, so a reconnecting
// browser sends the last one back as Last-Event-ID, and SubscribeFrom replays
// what it missed with no gap and no duplicate. When the hub cannot prove the
// replay is complete (the messages left the history ring, or the number is
// from before a restart), the client gets an "event: reset" and should
// reload its state.
func roomEvents(hub *neutronrealtime.Hub, room string) func(ctx context.Context, s *neutronrealtime.SSEStream) error {
	var conns atomic.Uint64
	return func(ctx context.Context, s *neutronrealtime.SSEStream) error {
		// A missing or malformed header reads as 0: "has seen nothing".
		after, _ := strconv.ParseUint(s.LastEventID(), 10, 64)

		c := neutronrealtime.NewConn(fmt.Sprintf("sse-%d", conns.Add(1)), 64)
		hub.Register(c)
		defer hub.Unregister(c)

		replay, complete := hub.SubscribeFrom(room, c, after)
		if !complete {
			if err := s.Send(neutronrealtime.Event{Name: "reset"}); err != nil {
				return err
			}
		}
		send := func(seq uint64, data []byte) error {
			return s.Send(neutronrealtime.Event{ID: strconv.FormatUint(seq, 10), Name: "message", Data: data})
		}
		for _, m := range replay {
			if err := send(m.Seq, m.Data); err != nil {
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
				if err := send(m.Seq, data); err != nil {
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
