package neutronrealtime_test

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutronrealtime"
)

type sseEvent struct{ id, name, data string }

// sseClient reads events from one stream, skipping comments.
type sseClient struct {
	resp   *http.Response
	r      *bufio.Reader
	cancel context.CancelFunc
}

func dialSSE(t *testing.T, url, lastEventID string) *sseClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	c := &sseClient{resp: resp, r: bufio.NewReader(resp.Body), cancel: cancel}
	t.Cleanup(c.close)
	return c
}

func (c *sseClient) close() {
	c.cancel()
	c.resp.Body.Close()
}

func (c *sseClient) next(t *testing.T) sseEvent {
	t.Helper()
	var e sseEvent
	var data []string
	got := false
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			t.Fatalf("stream ended: %v", err)
		}
		line = strings.TrimSuffix(line, "\n")
		switch {
		case line == "":
			if got {
				e.data = strings.Join(data, "\n")
				return e
			}
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "id: "):
			e.id, got = line[4:], true
		case strings.HasPrefix(line, "event: "):
			e.name, got = line[7:], true
		case strings.HasPrefix(line, "data: "):
			data, got = append(data, line[6:]), true
		}
	}
}

func waitRoomCount(t *testing.T, hub *neutronrealtime.Hub, room string, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for hub.RoomCount(room) != n {
		if time.Now().After(deadline) {
			t.Fatalf("RoomCount(%q) = %d, want %d", room, hub.RoomCount(room), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// expectMessages reads one message event per sequence number and checks its
// ID is "epoch:seq" in the room's current epoch, in the event and the data.
func expectMessages(t *testing.T, c *sseClient, epoch string, nums ...int) {
	t.Helper()
	for _, n := range nums {
		id := fmt.Sprintf("%s:%d", epoch, n)
		e := c.next(t)
		if e.name != "message" || e.id != id || !strings.Contains(e.data, `"id":"`+id+`"`) {
			t.Fatalf("got %+v, want message %s", e, id)
		}
	}
}

func expectReset(t *testing.T, c *sseClient, what string) {
	t.Helper()
	if e := c.next(t); e.name != "reset" {
		t.Fatalf("%s: first event %+v, want reset", what, e)
	}
}

// A client that reconnects with Last-Event-ID resumes with exactly the
// messages it missed and then live ones; one whose messages fell out of the
// ring, or whose ID belongs to another incarnation of the room (a restart,
// another replica, DropRoom), is told to reset first. This runs the code
// from Example_resumableSSE.
func TestSSEResumeWithLastEventID(t *testing.T) {
	hub := neutronrealtime.NewHub(neutronrealtime.WithHistory(4))
	srv := httptest.NewServer(neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{}, roomEvents(hub, "lobby")))
	t.Cleanup(srv.Close) // runs after the clients' cleanups, which end the streams

	epoch := postMessage(hub, "lobby", "a").Epoch // 1
	id := func(n int) string { return fmt.Sprintf("%s:%d", epoch, n) }
	c := dialSSE(t, srv.URL, "")
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "b") // 2, live
	expectMessages(t, c, epoch, 1, 2)
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	postMessage(hub, "lobby", "c") // 3, missed
	postMessage(hub, "lobby", "d") // 4, missed
	c = dialSSE(t, srv.URL, id(2))
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "e") // 5, live
	expectMessages(t, c, epoch, 3, 4, 5)
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	for _, text := range []string{"f", "g", "h", "i"} { // 6..9; the ring keeps 6..9
		postMessage(hub, "lobby", text)
	}
	c = dialSSE(t, srv.URL, id(4))
	expectReset(t, c, "resuming after evicted messages")
	expectMessages(t, c, epoch, 6, 7, 8, 9)
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	// A number beyond the latest, a bare number and garbage: reset, then live.
	for _, last := range []string{id(99), "9", "not-an-id"} {
		c = dialSSE(t, srv.URL, last)
		expectReset(t, c, "resuming from "+last)
		c.close()
	}

	// Another incarnation of the room: an ID whose number the new one has
	// already passed must not resume into it.
	hub.DropRoom("lobby")
	waitRoomCount(t, hub, "lobby", 0)
	var fresh string
	for _, text := range []string{"x", "y", "z"} {
		fresh = postMessage(hub, "lobby", text).Epoch
	}
	c = dialSSE(t, srv.URL, id(2))
	expectReset(t, c, "resuming across DropRoom") // and no replay: the client reloads
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "live") // 4
	expectMessages(t, c, fresh, 4)
}

// Two replicas (or a process before and after a restart) number the same
// room independently: an ID from one never resumes on the other.
func TestSSEResumeOnAnotherReplicaResets(t *testing.T) {
	a := neutronrealtime.NewHub(neutronrealtime.WithHistory(16))
	b := neutronrealtime.NewHub(neutronrealtime.WithHistory(16))
	srvB := httptest.NewServer(neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{}, roomEvents(b, "lobby")))
	t.Cleanup(srvB.Close)

	var seen neutronrealtime.Cursor
	for i := 0; i < 2; i++ {
		seen = postMessage(a, "lobby", "on a")
	}
	for i := 0; i < 5; i++ {
		postMessage(b, "lobby", "on b")
	}
	c := dialSSE(t, srvB.URL, seen.String())
	expectReset(t, c, "resuming on another replica")
}
