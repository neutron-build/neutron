package neutronrealtime_test

import (
	"bufio"
	"context"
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

func expectMessages(t *testing.T, c *sseClient, ids ...string) {
	t.Helper()
	for _, id := range ids {
		e := c.next(t)
		if e.name != "message" || e.id != id || !strings.Contains(e.data, `"seq":`+id+`,`) {
			t.Fatalf("got %+v, want message %s", e, id)
		}
	}
}

// A client that reconnects with Last-Event-ID resumes with exactly the
// messages it missed and then live ones; one whose number fell out of the
// ring, or is from before a restart, is told to reset first. This runs the
// code from Example_resumableSSE.
func TestSSEResumeWithLastEventID(t *testing.T) {
	hub := neutronrealtime.NewHub(neutronrealtime.WithHistory(4))
	srv := httptest.NewServer(neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{}, roomEvents(hub, "lobby")))
	t.Cleanup(srv.Close) // runs after the clients' cleanups, which end the streams

	postMessage(hub, "lobby", "a") // 1
	c := dialSSE(t, srv.URL, "")
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "b") // 2, live
	expectMessages(t, c, "1", "2")
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	postMessage(hub, "lobby", "c") // 3, missed
	postMessage(hub, "lobby", "d") // 4, missed
	c = dialSSE(t, srv.URL, "2")
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "e") // 5, live
	expectMessages(t, c, "3", "4", "5")
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	for _, text := range []string{"f", "g", "h", "i"} { // 6..9; the ring keeps 6..9
		postMessage(hub, "lobby", text)
	}
	c = dialSSE(t, srv.URL, "4")
	if e := c.next(t); e.name != "reset" {
		t.Fatalf("resuming after evicted messages: first event %+v, want reset", e)
	}
	expectMessages(t, c, "6", "7", "8", "9")
	c.close()
	waitRoomCount(t, hub, "lobby", 0)

	// A number from before a restart is beyond the latest: reset, then live.
	c = dialSSE(t, srv.URL, "99")
	if e := c.next(t); e.name != "reset" {
		t.Fatalf("resuming from a future number: first event %+v, want reset", e)
	}
	waitRoomCount(t, hub, "lobby", 1)
	postMessage(hub, "lobby", "j") // 10
	expectMessages(t, c, "10")
}
