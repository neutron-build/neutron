package nucleusbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutronrealtime"
	"github.com/neutron-build/neutron/go/nucleus"
)

// These need a live Nucleus or PostgreSQL, since LISTEN/NOTIFY is the whole
// point:
//
//	NEUTRON_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:55432/postgres \
//	    go test ./neutronrealtime/nucleusbridge/ -v

func testClient(t *testing.T) *nucleus.Client {
	t.Helper()
	url := os.Getenv("NEUTRON_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("NEUTRON_TEST_DATABASE_URL not set; skipping database integration test")
	}
	client, err := nucleus.Connect(context.Background(), url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	return client
}

// notifyUntil repeats NOTIFY until done closes, because a notification sent
// before the listener's LISTEN has run is not delivered to it. The caller's
// own timeout reports a notification that never arrives.
func notifyUntil(client *nucleus.Client, channel, payload string, done <-chan struct{}) {
	for {
		_ = client.Notify(context.Background(), channel, payload)
		select {
		case <-done:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestSSEForwardsNotifications(t *testing.T) {
	client := testClient(t)
	const channel = "nb_sse_test"
	srv := httptest.NewServer(neutronrealtime.NewSSEHandler(neutronrealtime.SSEOptions{}, SSE(client, channel)))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	got := make(chan []string, 1)
	go func() {
		br := bufio.NewReader(resp.Body)
		var lines []string
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if line == "\n" && len(lines) > 0 {
				got <- lines
				return
			}
			if line != "\n" && !strings.HasPrefix(line, ":") {
				lines = append(lines, strings.TrimSuffix(line, "\n"))
			}
		}
	}()
	done := make(chan struct{})
	go notifyUntil(client, channel, "hello", done)

	select {
	case lines := <-got:
		close(done)
		if len(lines) != 2 || lines[0] != "event: "+channel || !strings.HasPrefix(lines[1], "data: ") {
			t.Fatalf("event = %q", lines)
		}
		var data map[string]string
		if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[1], "data: ")), &data); err != nil {
			t.Fatal(err)
		}
		if data["channel"] != channel || data["payload"] != "hello" {
			t.Fatalf("data = %v", data)
		}
	case <-time.After(6 * time.Second):
		close(done)
		t.Fatal("no event")
	}
}

func TestToHubBroadcastsPayloads(t *testing.T) {
	client := testClient(t)
	const channel = "nb_hub_test"
	hub := neutronrealtime.NewHub()
	c := neutronrealtime.NewConn("c", 64)
	hub.Register(c)
	hub.Subscribe("room", c)

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- ToHub(ctx, client, channel, hub, "room") }()

	received := make(chan struct{})
	go notifyUntil(client, channel, "payload-1", received)
	select {
	case msg := <-c.Send:
		close(received)
		if string(msg) != "payload-1" {
			t.Fatalf("broadcast %q", msg)
		}
	case <-time.After(6 * time.Second):
		close(received)
		t.Fatal("no broadcast")
	}

	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("ToHub returned %v after cancel, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ToHub did not return after cancel")
	}
}
