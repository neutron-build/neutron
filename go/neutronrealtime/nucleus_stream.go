package neutronrealtime

import (
	"context"
	"encoding/json"
)

// nucleusNotification matches nucleus.Notification, and nucleusListener a
// *nucleus.Client, without importing the nucleus package: that import is
// what linked the database driver (pgx) into every binary that used this
// package. Callers pass a *nucleus.Client as before; the type arguments
// are inferred.
type nucleusNotification interface {
	~struct {
		Channel string
		Payload string
	}
}

type nucleusListener[N nucleusNotification] interface {
	Listen(ctx context.Context, channel string, handler func(N)) error
}

// notificationFields returns a notification's channel and payload.
func notificationFields[N nucleusNotification](n N) (channel, payload string) {
	s := struct {
		Channel string
		Payload string
	}(n)
	return s.Channel, s.Payload
}

// NucleusStream returns an SSE stream function that bridges Nucleus
// LISTEN/NOTIFY to Server-Sent Events. Each notification is forwarded
// as an SSE event. client is a *nucleus.Client.
//
// Deprecated: use nucleusbridge.SSE with NewSSEHandler. NucleusStream will
// be removed in a later release.
func NucleusStream[C nucleusListener[N], N nucleusNotification](client C, channel string) func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
	return func(ctx interface{ Done() <-chan struct{} }, send func(string, []byte) error) error {
		// We need a real context.Context for the nucleus Listen call
		stdCtx, ok := ctx.(context.Context)
		if !ok {
			return nil
		}

		return client.Listen(stdCtx, channel, func(n N) {
			ch, payload := notificationFields(n)
			data, _ := json.Marshal(map[string]string{
				"channel": ch,
				"payload": payload,
			})
			_ = send(channel, data)
		})
	}
}

// NucleusHubBridge listens on a Nucleus channel and broadcasts
// notifications to a Hub room. It blocks until the context is cancelled.
// client is a *nucleus.Client.
//
// Deprecated: use nucleusbridge.ToHub, which behaves the same. This function
// will be removed in a later release.
func NucleusHubBridge[C nucleusListener[N], N nucleusNotification](ctx context.Context, client C, channel string, hub *Hub, room string) error {
	return client.Listen(ctx, channel, func(n N) {
		_, payload := notificationFields(n)
		hub.Broadcast(room, []byte(payload))
	})
}
