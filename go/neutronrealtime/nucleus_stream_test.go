package neutronrealtime

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/nucleus"
)

// The deprecated bridges keep working until they are removed. Run with a
// live Nucleus or PostgreSQL:
//
//	NEUTRON_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:55432/postgres \
//	    go test ./neutronrealtime/ -run Deprecated -v

func deprecatedTestClient(t *testing.T) *nucleus.Client {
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

// notifyRepeatedly sends NOTIFY until stop closes: one sent before LISTEN
// has run would be lost.
func notifyRepeatedly(client *nucleus.Client, channel, payload string, stop <-chan struct{}) {
	for {
		_ = client.Notify(context.Background(), channel, payload)
		select {
		case <-stop:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestDeprecatedNucleusStreamStillWorks(t *testing.T) {
	client := deprecatedTestClient(t)
	const channel = "nr_deprecated_stream"
	srv := httptest.NewServer(SSEHandler(NucleusStream(client, channel)))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	stop := make(chan struct{})
	defer close(stop)
	go notifyRepeatedly(client, channel, "hi", stop)

	frame := make(chan string, 1)
	go func() {
		f, _ := readFrame(bufio.NewReader(resp.Body))
		frame <- f
	}()
	select {
	case f := <-frame:
		want := "event: " + channel + "\ndata: {\"channel\":\"" + channel + "\",\"payload\":\"hi\"}\n\n"
		if f != want {
			t.Fatalf("frame = %q, want %q", f, want)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("no event")
	}
}

func TestDeprecatedNucleusHubBridgeStillWorks(t *testing.T) {
	client := deprecatedTestClient(t)
	const channel = "nr_deprecated_hub"
	hub := NewHub()
	c := NewConn("c", 64)
	hub.Register(c)
	hub.Subscribe("room", c)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = NucleusHubBridge(ctx, client, channel, hub, "room") }()

	stop := make(chan struct{})
	defer close(stop)
	go notifyRepeatedly(client, channel, "p", stop)
	select {
	case msg := <-c.Send:
		if string(msg) != "p" {
			t.Fatalf("broadcast %q", msg)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("no broadcast")
	}
}

// NucleusStream needs a context.Context; given anything else it returns at
// once, as it always has. (A *nucleus.Client argument still infers the type
// parameters; only an untyped nil needs the conversion.)
func TestDeprecatedNucleusStreamWithoutContext(t *testing.T) {
	if err := NucleusStream((*nucleus.Client)(nil), "x")(doneOnly{}, func(string, []byte) error { return nil }); err != nil {
		t.Fatalf("err = %v", err)
	}
}

type doneOnly struct{ ch chan struct{} }

func (d doneOnly) Done() <-chan struct{} { return d.ch }

// fakeListener has *nucleus.Client's Listen signature, so the deprecated
// bridges' type inference and field mapping are checked without a database.
type fakeListener struct{ n nucleus.Notification }

func (f fakeListener) Listen(_ context.Context, _ string, handler func(nucleus.Notification)) error {
	handler(f.n)
	return nil
}

func TestDeprecatedBridgesForwardNotificationFields(t *testing.T) {
	client := fakeListener{nucleus.Notification{Channel: "orders", Payload: "42"}}

	var gotEvent, gotData string
	err := NucleusStream(client, "orders")(context.Background(), func(event string, data []byte) error {
		gotEvent, gotData = event, string(data)
		return nil
	})
	if err != nil || gotEvent != "orders" || gotData != `{"channel":"orders","payload":"42"}` {
		t.Errorf("NucleusStream sent (%q, %q, %v)", gotEvent, gotData, err)
	}

	hub := NewHub()
	c := NewConn("c", 1)
	hub.Register(c)
	hub.Subscribe("room", c)
	if err := NucleusHubBridge(context.Background(), client, "orders", hub, "room"); err != nil {
		t.Fatal(err)
	}
	if msg := <-c.Send; string(msg) != "42" {
		t.Errorf("NucleusHubBridge broadcast %q, want the payload", msg)
	}
}
