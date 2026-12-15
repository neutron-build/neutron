// Package nucleusbridge connects Nucleus (or PostgreSQL) LISTEN/NOTIFY to
// neutronrealtime: to a Server-Sent Events stream, or to a Hub room.
//
// It lives apart from neutronrealtime so that the realtime package does not
// pull in the database driver: importing neutronrealtime alone does not
// require nucleus or pgx once the deprecated NucleusStream and
// NucleusHubBridge are removed. Import this package only if you bridge
// notifications.
package nucleusbridge

import (
	"context"
	"encoding/json"

	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/nucleus"
)

// SSE returns a stream function for neutronrealtime.NewSSEHandler that
// forwards every notification on channel as one event. The event's name is
// channel and its data is the JSON object {"channel": ..., "payload": ...}.
//
// It holds one pooled connection for as long as the stream is open, and
// returns when the stream's context is done (client gone, graceful drain) or
// a send fails.
//
//	app.Router().Handle("GET /events", neutronrealtime.NewSSEHandler(
//		neutronrealtime.SSEOptions{}, nucleusbridge.SSE(client, "orders")))
func SSE(client *nucleus.Client, channel string) func(ctx context.Context, s *neutronrealtime.SSEStream) error {
	return func(ctx context.Context, s *neutronrealtime.SSEStream) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		// Listen calls the handler on its own goroutine, one notification at
		// a time, so sendErr needs no lock.
		var sendErr error
		err := client.Listen(ctx, channel, func(n nucleus.Notification) {
			if sendErr != nil {
				return
			}
			data, _ := json.Marshal(map[string]string{
				"channel": n.Channel,
				"payload": n.Payload,
			})
			if err := s.Send(neutronrealtime.Event{Name: channel, Data: data}); err != nil {
				sendErr = err
				cancel()
			}
		})
		if sendErr != nil {
			return sendErr
		}
		return err
	}
}

// ToHub listens on a Nucleus channel and broadcasts each notification's
// payload to a hub room with Hub.Broadcast (unsequenced). It blocks until
// ctx is cancelled, returning nil then, or until listening fails.
func ToHub(ctx context.Context, client *nucleus.Client, channel string, hub *neutronrealtime.Hub, room string) error {
	return client.Listen(ctx, channel, func(n nucleus.Notification) {
		hub.Broadcast(room, []byte(n.Payload))
	})
}
