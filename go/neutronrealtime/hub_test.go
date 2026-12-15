package neutronrealtime

import (
	"fmt"
	"sync"
	"testing"
)

// P0.2: concurrent Broadcast + Unregister must not panic (send on closed
// channel) nor race. Run with -race. Before the fix this panicked.
func TestHubConcurrentBroadcastUnregisterNoPanic(t *testing.T) {
	h := NewHub()
	const n = 40
	conns := make([]*Conn, n)
	for i := 0; i < n; i++ {
		c := NewConn(fmt.Sprintf("c%d", i), 1)
		conns[i] = c
		h.Register(c)
		h.Subscribe("room", c)
		// Drain so a full buffer doesn't matter.
		go func(c *Conn) {
			for range c.Send {
			}
		}(c)
	}

	var wg sync.WaitGroup
	for b := 0; b < 4; b++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				h.Broadcast("room", []byte("x"))
				h.BroadcastAll([]byte("y"))
			}
		}()
	}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(c *Conn) {
			defer wg.Done()
			h.Unregister(c)
		}(conns[i])
	}
	wg.Wait()

	// Double-unregister must be safe (idempotent, no double-close panic).
	h.Unregister(conns[0])
}

func TestHubRegisterUnregister(t *testing.T) {
	hub := NewHub()
	conn := NewConn("c1", 10)

	hub.Register(conn)
	if hub.ConnectionCount() != 1 {
		t.Errorf("connections = %d, want 1", hub.ConnectionCount())
	}

	hub.Unregister(conn)
	if hub.ConnectionCount() != 0 {
		t.Errorf("connections = %d, want 0", hub.ConnectionCount())
	}
}

func TestHubSubscribeBroadcast(t *testing.T) {
	hub := NewHub()
	c1 := NewConn("c1", 10)
	c2 := NewConn("c2", 10)
	c3 := NewConn("c3", 10)

	hub.Register(c1)
	hub.Register(c2)
	hub.Register(c3)

	hub.Subscribe("room1", c1)
	hub.Subscribe("room1", c2)
	// c3 not in room1

	hub.Broadcast("room1", []byte("hello"))

	// c1 and c2 should receive
	select {
	case msg := <-c1.Send:
		if string(msg) != "hello" {
			t.Errorf("c1 msg = %q", string(msg))
		}
	default:
		t.Error("c1 should have received message")
	}

	select {
	case msg := <-c2.Send:
		if string(msg) != "hello" {
			t.Errorf("c2 msg = %q", string(msg))
		}
	default:
		t.Error("c2 should have received message")
	}

	// c3 should not
	select {
	case <-c3.Send:
		t.Error("c3 should not have received message")
	default:
		// expected
	}
}

func TestHubBroadcastAll(t *testing.T) {
	hub := NewHub()
	c1 := NewConn("c1", 10)
	c2 := NewConn("c2", 10)
	hub.Register(c1)
	hub.Register(c2)

	hub.BroadcastAll([]byte("global"))

	select {
	case msg := <-c1.Send:
		if string(msg) != "global" {
			t.Errorf("c1 = %q", string(msg))
		}
	default:
		t.Error("c1 should have received")
	}
	select {
	case msg := <-c2.Send:
		if string(msg) != "global" {
			t.Errorf("c2 = %q", string(msg))
		}
	default:
		t.Error("c2 should have received")
	}
}

func TestHubRoomCount(t *testing.T) {
	hub := NewHub()
	c1 := NewConn("c1", 10)
	c2 := NewConn("c2", 10)
	hub.Register(c1)
	hub.Register(c2)
	hub.Subscribe("room1", c1)
	hub.Subscribe("room1", c2)

	if hub.RoomCount("room1") != 2 {
		t.Errorf("room count = %d, want 2", hub.RoomCount("room1"))
	}
}

func TestHubUnsubscribe(t *testing.T) {
	hub := NewHub()
	c1 := NewConn("c1", 10)
	hub.Register(c1)
	hub.Subscribe("room1", c1)
	hub.Unsubscribe("room1", c1)

	if hub.RoomCount("room1") != 0 {
		t.Errorf("room count = %d, want 0", hub.RoomCount("room1"))
	}
}

func TestHubUnregisterCleansRooms(t *testing.T) {
	hub := NewHub()
	c1 := NewConn("c1", 10)
	hub.Register(c1)
	hub.Subscribe("room1", c1)
	hub.Subscribe("room2", c1)
	hub.Unregister(c1)

	if hub.RoomCount("room1") != 0 {
		t.Errorf("room1 count = %d, want 0", hub.RoomCount("room1"))
	}
	if hub.RoomCount("room2") != 0 {
		t.Errorf("room2 count = %d, want 0", hub.RoomCount("room2"))
	}
}

func TestConnStruct(t *testing.T) {
	c := NewConn("test-id", 5)
	if c.ID != "test-id" {
		t.Errorf("ID = %q", c.ID)
	}
}

// A full Send buffer drops broadcasts without blocking, and the connection
// counts each one so a consumer can report backpressure (NI-008). Delivered
// messages and messages offered after Unregister are not counted.
func TestConnDroppedCountsBufferOverflow(t *testing.T) {
	h := NewHub()
	slow := NewConn("slow", 2)
	fast := NewConn("fast", 16)
	h.Register(slow)
	h.Register(fast)
	h.Subscribe("room", slow)
	h.Subscribe("room", fast)

	for i := 0; i < 5; i++ {
		h.Broadcast("room", []byte(fmt.Sprintf("m%d", i)))
	}
	if got := slow.Dropped(); got != 3 {
		t.Fatalf("slow.Dropped() = %d, want 3", got)
	}
	if got := fast.Dropped(); got != 0 {
		t.Fatalf("fast.Dropped() = %d, want 0", got)
	}
	if got := string(<-slow.Send); got != "m0" {
		t.Fatalf("first delivered message = %q, want m0 (drops are the newest)", got)
	}

	h.BroadcastAll([]byte("m5")) // one slot free again: delivered
	h.BroadcastAll([]byte("m6")) // full: dropped
	if got := slow.Dropped(); got != 4 {
		t.Fatalf("after BroadcastAll slow.Dropped() = %d, want 4", got)
	}

	h.Unregister(slow)
	slow.trySend([]byte("late"))
	if got := slow.Dropped(); got != 4 {
		t.Fatalf("send after Unregister counted as a drop: %d", got)
	}
}
