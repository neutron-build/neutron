package neutronrealtime

import (
	"fmt"
	"strings"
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

// pub publishes "<room>:<seq>" and returns the assigned number.
func pub(h *Hub, room string) uint64 {
	return h.Publish(room, func(pos Cursor) []byte { return []byte(fmt.Sprintf("%s:%d", room, pos.Seq)) }).Seq
}

// at is the position seq in room's current incarnation.
func at(h *Hub, room string, seq uint64) Cursor {
	return Cursor{Epoch: h.Latest(room).Epoch, Seq: seq}
}

func seqs(msgs []Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Seq
	}
	return out
}

func equalSeqs(a []uint64, b ...uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Publish numbers a room's messages from 1, hands the number to encode and
// delivers exactly the bytes encode returned.
func TestHubPublishAssignsSeqAndUsesEncodedBytes(t *testing.T) {
	h := NewHub()
	c := NewConn("c", 8)
	h.Register(c)
	h.Subscribe("r", c)

	for want := uint64(1); want <= 3; want++ {
		if got := pub(h, "r"); got != want {
			t.Fatalf("Publish = %d, want %d", got, want)
		}
		if got, want := string(<-c.Send), fmt.Sprintf("r:%d", want); got != want {
			t.Fatalf("delivered %q, want %q", got, want)
		}
	}
	if got := pub(h, "other"); got != 0 {
		t.Fatalf("Publish to a room with no members and no history = %d, want 0", got)
	}
}

// With history off nothing is recorded, so only an up-to-date client is told
// its (empty) replay is complete.
func TestHubHistoryOffByDefault(t *testing.T) {
	h := NewHub()
	c := NewConn("c", 8)
	h.Register(c)
	h.Subscribe("r", c)
	pub(h, "r")
	pub(h, "r")

	if msgs, complete := h.History("r", at(h, "r", 0)); len(msgs) != 0 || complete {
		t.Fatalf("History(0) = %v, %v; want nothing, incomplete", seqs(msgs), complete)
	}
	if msgs, complete := h.History("r", at(h, "r", 2)); len(msgs) != 0 || !complete {
		t.Fatalf("History(latest) = %v, %v; want nothing, complete", seqs(msgs), complete)
	}
	if msgs, complete := h.History("missing", Cursor{}); len(msgs) != 0 || !complete {
		t.Fatalf("History of an unknown room from 0 = %v, %v; want nothing, complete", seqs(msgs), complete)
	}
}

// Once the ring overflows, a client asking for numbers that were evicted gets
// what is left and complete=false; a client within the ring gets the rest and
// complete=true; a number beyond the latest (a restart) is incomplete.
func TestHubHistoryRingOverflowReportsGap(t *testing.T) {
	h := NewHub(WithHistory(3))
	for i := 0; i < 5; i++ {
		pub(h, "r") // no members: recorded only
	}

	cases := []struct {
		after    uint64
		want     []uint64
		complete bool
	}{
		{0, []uint64{3, 4, 5}, false},
		{1, []uint64{3, 4, 5}, false},
		{2, []uint64{3, 4, 5}, true},
		{3, []uint64{4, 5}, true},
		{4, []uint64{5}, true},
		{5, nil, true},
		{6, nil, false},
		{900, nil, false},
	}
	for _, tc := range cases {
		msgs, complete := h.History("r", at(h, "r", tc.after))
		if !equalSeqs(seqs(msgs), tc.want...) || complete != tc.complete {
			t.Errorf("History(%d) = %v, %v; want %v, %v", tc.after, seqs(msgs), complete, tc.want, tc.complete)
		}
	}
	msgs, _ := h.History("r", at(h, "r", 3))
	if string(msgs[0].Data) != "r:4" || string(msgs[1].Data) != "r:5" {
		t.Errorf("history data = %q, %q", msgs[0].Data, msgs[1].Data)
	}
}

// Before the ring fills, history from 0 is complete.
func TestHubHistoryCompleteBeforeOverflow(t *testing.T) {
	h := NewHub(WithHistory(4))
	pub(h, "r")
	pub(h, "r")
	if msgs, complete := h.History("r", at(h, "r", 0)); !equalSeqs(seqs(msgs), 1, 2) || !complete {
		t.Fatalf("History(0) = %v, %v; want [1 2], true", seqs(msgs), complete)
	}
}

// A room with history outlives its last member; DropRoom frees it, and the
// next publish starts again from 1, so an old number reads as a gap.
func TestHubDropRoomFreesHistory(t *testing.T) {
	h := NewHub(WithHistory(8))
	c := NewConn("c", 8)
	h.Register(c)
	h.Subscribe("r", c)
	pub(h, "r")
	pub(h, "r")
	h.Unsubscribe("r", c)

	if msgs, _ := h.History("r", at(h, "r", 0)); len(msgs) != 2 {
		t.Fatalf("history lost when the last member left: %v", seqs(msgs))
	}

	h.Subscribe("r", c)
	old := h.Latest("r")
	h.DropRoom("r")
	if n := h.RoomCount("r"); n != 0 {
		t.Fatalf("RoomCount after DropRoom = %d", n)
	}
	h.mu.RLock()
	_, kept := h.rooms["r"]
	h.mu.RUnlock()
	if kept {
		t.Fatal("DropRoom left the room's state in the hub")
	}
	c.mu.Lock()
	inRoom := c.rooms["r"]
	c.mu.Unlock()
	if inRoom {
		t.Fatal("DropRoom left the room in the connection's room set")
	}
	if h.ConnectionCount() != 1 {
		t.Fatal("DropRoom unregistered the connection")
	}

	if got := pub(h, "r"); got != 1 {
		t.Fatalf("first Publish after DropRoom = %d, want 1", got)
	}
	if _, complete := h.History("r", old); complete {
		t.Fatal("a cursor from before DropRoom must report a gap")
	}
	<-c.Send // r:1 and r:2 from before the drop
	<-c.Send
	select {
	case m := <-c.Send:
		t.Fatalf("a dropped room's former member received %q", m)
	default:
	}
}

// Without history a room is forgotten when its last member leaves, so its
// counter does not grow memory for every room ever used.
func TestHubRoomWithoutHistoryForgottenWhenEmpty(t *testing.T) {
	h := NewHub()
	c := NewConn("c", 8)
	h.Register(c)
	h.Subscribe("r", c)
	pub(h, "r")
	h.Unregister(c)
	h.mu.RLock()
	n := len(h.rooms)
	h.mu.RUnlock()
	if n != 0 {
		t.Fatalf("%d rooms kept after the last member left", n)
	}
}

// Broadcast stays unsequenced: it does not consume a number or enter history.
func TestHubBroadcastIsNotRecorded(t *testing.T) {
	h := NewHub(WithHistory(8))
	c := NewConn("c", 8)
	h.Register(c)
	h.Subscribe("r", c)
	pub(h, "r")
	h.Broadcast("r", []byte("plain"))
	if got := pub(h, "r"); got != 2 {
		t.Fatalf("Publish after Broadcast = %d, want 2", got)
	}
	if msgs, _ := h.History("r", at(h, "r", 0)); !equalSeqs(seqs(msgs), 1, 2) {
		t.Fatalf("history = %v, want [1 2]", seqs(msgs))
	}
}

func TestWithHistoryRejectsNegative(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("WithHistory(-1) did not panic")
		}
	}()
	WithHistory(-1)
}

// parseSeq reads the number back out of a message built by pub.
func parseSeq(t testing.TB, b []byte) uint64 {
	var room string
	var seq uint64
	if _, err := fmt.Sscanf(strings.Replace(string(b), ":", " ", 1), "%s %d", &room, &seq); err != nil {
		t.Fatalf("bad message %q: %v", b, err)
	}
	return seq
}

// Many goroutines publishing to one room: every subscriber sees strictly
// increasing, consecutive numbers, and the publishers got each number once.
func TestHubConcurrentPublishDeliversInSeqOrder(t *testing.T) {
	const publishers, each, subs = 8, 200, 5
	h := NewHub(WithHistory(16))
	conns := make([]*Conn, subs)
	for i := range conns {
		conns[i] = NewConn(fmt.Sprintf("c%d", i), publishers*each)
		h.Register(conns[i])
		h.Subscribe("r", conns[i])
	}

	var wg sync.WaitGroup
	assigned := make(chan uint64, publishers*each)
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				assigned <- pub(h, "r")
				if i%50 == 0 {
					h.Broadcast("other", []byte("noise"))
				}
			}
		}()
	}
	wg.Wait()
	close(assigned)

	seen := make(map[uint64]bool)
	for s := range assigned {
		if seen[s] {
			t.Fatalf("seq %d assigned twice", s)
		}
		seen[s] = true
	}
	for _, c := range conns {
		for want := uint64(1); want <= publishers*each; want++ {
			if got := parseSeq(t, <-c.Send); got != want {
				t.Fatalf("%s received seq %d, want %d", c.ID, got, want)
			}
		}
		if c.Dropped() != 0 {
			t.Fatalf("%s dropped %d", c.ID, c.Dropped())
		}
	}
}

// SubscribeFrom racing Publish: for every subscriber, replay followed by live
// delivery is exactly 1..N, with no gap and no duplicate.
func TestHubSubscribeFromRacingPublishHasNoGapOrDuplicate(t *testing.T) {
	const total, subs = 2000, 20
	h := NewHub(WithHistory(total))

	type result struct {
		c      *Conn
		replay []Message
		ok     bool
	}
	results := make(chan result, subs)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < total; i++ {
			pub(h, "r")
		}
	}()
	for i := 0; i < subs; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := NewConn(fmt.Sprintf("s%d", i), total)
			h.Register(c)
			replay, ok := h.SubscribeFrom("r", c, Cursor{})
			results <- result{c, replay, ok}
		}(i)
	}
	wg.Wait()
	close(results)

	for r := range results {
		if !r.ok {
			t.Fatalf("%s: replay from 0 reported incomplete with a ring of %d", r.c.ID, total)
		}
		next := uint64(1)
		for _, m := range r.replay {
			if m.Seq != next {
				t.Fatalf("%s: replay has seq %d, want %d", r.c.ID, m.Seq, next)
			}
			next++
		}
	live:
		for {
			select {
			case b := <-r.c.Send:
				if got := parseSeq(t, b); got != next {
					t.Fatalf("%s: live seq %d, want %d (replay ended at %d)", r.c.ID, got, next, len(r.replay))
				}
				next++
			default:
				break live
			}
		}
		if next != total+1 {
			t.Fatalf("%s: saw up to %d, want %d", r.c.ID, next-1, total)
		}
	}
}

// A cursor from another incarnation of a room never resumes, even when its
// sequence number is within the current incarnation's range: the numbers
// name different messages. This covers DropRoom, a process restart and a
// reconnect to another replica (each a different epoch).
func TestHubCursorFromAnotherIncarnationIsIncomplete(t *testing.T) {
	t.Run("DropRoom", func(t *testing.T) {
		h := NewHub(WithHistory(16))
		for i := 0; i < 3; i++ {
			pub(h, "r")
		}
		seen := h.Latest("r") // the client saw 1..3
		h.DropRoom("r")
		for i := 0; i < 5; i++ { // the new incarnation passes the client's number
			pub(h, "r")
		}
		if msgs, complete := h.History("r", seen); complete || len(msgs) != 0 {
			t.Fatalf("History(old cursor) = %v, %v; want nothing, incomplete", seqs(msgs), complete)
		}
		c := NewConn("c", 8)
		h.Register(c)
		if msgs, complete := h.SubscribeFrom("r", c, seen); complete || len(msgs) != 0 {
			t.Fatalf("SubscribeFrom(old cursor) = %v, %v; want nothing, incomplete", seqs(msgs), complete)
		}
	})
	t.Run("restart or another replica", func(t *testing.T) {
		before, after := NewHub(WithHistory(16)), NewHub(WithHistory(16))
		for i := 0; i < 3; i++ {
			pub(before, "r")
		}
		seen := before.Latest("r")
		for i := 0; i < 5; i++ {
			pub(after, "r")
		}
		if seen.Epoch == after.Latest("r").Epoch {
			t.Fatal("two hubs gave a room the same epoch")
		}
		if msgs, complete := after.History("r", seen); complete || len(msgs) != 0 {
			t.Fatalf("History(cursor from another hub) = %v, %v; want nothing, incomplete", seqs(msgs), complete)
		}
	})
	t.Run("number without epoch", func(t *testing.T) {
		h := NewHub(WithHistory(16))
		for i := 0; i < 5; i++ {
			pub(h, "r")
		}
		if msgs, complete := h.History("r", Cursor{Seq: 3}); complete || len(msgs) != 0 {
			t.Fatalf("History({Seq: 3}) = %v, %v; want nothing, incomplete", seqs(msgs), complete)
		}
	})
}

// Messages and Publish carry the room's epoch, and Latest reports it; with
// history on, Latest creates the room, so a snapshot taken before the first
// message is still tied to this incarnation.
func TestHubLatestAndMessageCursor(t *testing.T) {
	h := NewHub(WithHistory(4))
	start := h.Latest("r")
	if start.Epoch == "" || start.Seq != 0 {
		t.Fatalf("Latest of a new room = %+v, want an epoch and seq 0", start)
	}
	pos := h.Publish("r", func(Cursor) []byte { return []byte("x") })
	if pos != (Cursor{Epoch: start.Epoch, Seq: 1}) {
		t.Fatalf("Publish = %+v, want %s:1", pos, start.Epoch)
	}
	msgs, complete := h.History("r", start)
	if !complete || len(msgs) != 1 || msgs[0].Cursor() != pos {
		t.Fatalf("History(start) = %+v, %v", msgs, complete)
	}
	h.DropRoom("r")
	if _, complete := h.History("r", start); complete {
		t.Fatal("a snapshot cursor from before DropRoom resumed")
	}
	if got := NewHub().Latest("none"); got != (Cursor{}) {
		t.Fatalf("Latest without history of a missing room = %+v, want zero", got)
	}
}

func TestCursorStringRoundTrip(t *testing.T) {
	for _, c := range []Cursor{{}, {Epoch: "0123abcd", Seq: 0}, {Epoch: "e", Seq: 42}} {
		got, err := ParseCursor(c.String())
		if err != nil || got != c {
			t.Errorf("ParseCursor(%q) = %+v, %v; want %+v", c.String(), got, err, c)
		}
	}
	for _, bad := range []string{"42", ":42", "e:", "e:x", "e:-1", "e:1:2"} {
		if _, err := ParseCursor(bad); err == nil {
			t.Errorf("ParseCursor(%q) accepted", bad)
		}
	}
}
