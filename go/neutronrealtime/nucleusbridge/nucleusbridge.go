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
	"errors"
	"time"

	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/nucleus"
)

// SSE returns a stream function for neutronrealtime.NewSSEHandler that
// forwards every notification on channel as one event. The event's name is
// channel and its data is the JSON object {"channel": ..., "payload": ...}.
//
// It holds one pooled connection for as long as the stream is open, and
// returns when the stream's context is done (client gone, graceful drain), a
// send fails, or the listening connection fails. That includes the server
// ending an idle session: Nucleus's idle_session_timeout (and PostgreSQL's)
// counts a connection waiting on LISTEN as idle, so the stream ends when the
// timeout fires. EventSource clients reconnect on their own; set the timeout
// above your longest quiet period, or to 0, if streams should outlive it.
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
// ctx is cancelled and then returns nil.
//
// When the listening connection fails (the server's idle_session_timeout or
// a restart ends the session, the network drops, the pool cannot connect),
// ToHub waits and listens again on a fresh connection, backing off from 100ms
// to 30s between failed attempts; the wait resets once a connection has been
// up for a while. Notifications sent while it is not listening are lost:
// LISTEN/NOTIFY does not buffer for absent listeners. Pass WithOnError to see
// each failure, and WithBackoff to change the delays.
func ToHub(ctx context.Context, client *nucleus.Client, channel string, hub *neutronrealtime.Hub, room string, opts ...ToHubOption) error {
	cfg := toHubConfig{initial: 100 * time.Millisecond, max: 30 * time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	delay := cfg.initial
	for {
		started := time.Now()
		err := client.Listen(ctx, channel, func(n nucleus.Notification) {
			hub.Broadcast(room, []byte(n.Payload))
		})
		if ctx.Err() != nil {
			return nil
		}
		if err == nil {
			err = errors.New("nucleusbridge: listen ended")
		}
		if cfg.onError != nil {
			cfg.onError(err)
		}
		// A connection that stayed up longer than the current maximum wait
		// was healthy: start again from the shortest delay.
		if time.Since(started) > cfg.max {
			delay = cfg.initial
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
		delay = min(delay*2, cfg.max)
	}
}

// ToHubOption configures ToHub.
type ToHubOption func(*toHubConfig)

type toHubConfig struct {
	initial, max time.Duration
	onError      func(error)
}

// WithBackoff sets the first and the longest wait between ToHub's attempts
// to listen again. Non-positive values keep the defaults (100ms, 30s); max
// is raised to initial if it is smaller.
func WithBackoff(initial, max time.Duration) ToHubOption {
	return func(c *toHubConfig) {
		if initial > 0 {
			c.initial = initial
		}
		if max > 0 {
			c.max = max
		}
		if c.max < c.initial {
			c.max = c.initial
		}
	}
}

// WithOnError calls fn with each error that ends a ToHub listening
// connection, before ToHub waits and listens again. fn runs on ToHub's
// goroutine.
func WithOnError(fn func(error)) ToHubOption {
	return func(c *toHubConfig) { c.onError = fn }
}
