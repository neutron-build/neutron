package neutronrealtime

import (
	"sync"
	"sync/atomic"
)

// Conn represents a client connection (WebSocket or other transport).
type Conn struct {
	ID     string
	Send   chan []byte
	rooms  map[string]bool
	mu     sync.Mutex
	closed bool

	dropped atomic.Uint64
}

// trySend delivers msg without blocking. It is safe against a concurrent
// Unregister: the `closed` flag and the send are both guarded by c.mu, so a
// broadcast can never send on a closed channel (which would panic). Messages
// are dropped if the buffer is full or the connection is closed.
func (c *Conn) trySend(msg []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	select {
	case c.Send <- msg:
	default:
		c.dropped.Add(1)
	}
}

// TrySend queues msg for this connection without blocking. It returns false
// when msg was not queued: the Send buffer was full (the drop is counted in
// Dropped) or the connection has been unregistered (not counted).
//
// Use it, rather than writing to Send directly, to reply to one client from
// application code: a direct send blocks when the buffer is full and panics
// once the connection is closed.
func (c *Conn) TrySend(msg []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	select {
	case c.Send <- msg:
		return true
	default:
		c.dropped.Add(1)
		return false
	}
}

// Dropped reports how many messages a broadcast has discarded for this
// connection because its Send buffer was full. The count is monotonic for
// the life of the Conn; a consumer that wants to tell the client "N messages
// were skipped" can diff successive reads. Messages offered after the
// connection was unregistered are not counted: there is no client left to
// tell.
func (c *Conn) Dropped() uint64 {
	return c.dropped.Load()
}

// NewConn creates a new connection.
func NewConn(id string, bufSize int) *Conn {
	return &Conn{
		ID:    id,
		Send:  make(chan []byte, bufSize),
		rooms: make(map[string]bool),
	}
}

// Message is one entry of a room's history: the bytes Publish recorded for
// sequence number Seq.
type Message struct {
	Seq  uint64
	Data []byte
}

// HubOption configures a Hub.
type HubOption func(*Hub)

// WithHistory keeps the last n published messages of every room, so a client
// that reconnects can be sent what it missed (History, SubscribeFrom). The
// default is 0: no history. It panics if n is negative.
//
// A room with history outlives its last member, keeping its ring and its
// sequence counter, until DropRoom removes it. An application with many
// short-lived rooms calls DropRoom when it is done with one.
func WithHistory(n int) HubOption {
	if n < 0 {
		panic("neutronrealtime: WithHistory needs n >= 0")
	}
	return func(h *Hub) { h.history = n }
}

// Hub manages WebSocket/realtime connections with room-based broadcasting.
//
// A room carries a sequence counter. Publish numbers each message it sends,
// and, with WithHistory, records it so a reconnecting client can resume from
// the last number it saw. Broadcast and BroadcastAll stay unsequenced and
// unrecorded. The hub never chooses the wire format: Publish hands the number
// to an encode callback and sends the bytes it returns.
type Hub struct {
	mu          sync.RWMutex
	connections map[string]*Conn
	rooms       map[string]*hubRoom
	history     int
}

// hubRoom is one room's state. Membership changes hold both h.mu (write) and
// r.mu, so either lock is enough to read members. Publish and Broadcast
// deliver while holding r.mu, which keeps every subscriber's delivery order
// equal to seq order; that is safe because trySend never blocks.
//
// Lock order: Hub.mu, then hubRoom.mu, then Conn.mu.
type hubRoom struct {
	mu      sync.Mutex
	members map[string]*Conn
	seq     uint64    // last assigned sequence number
	ring    []Message // the newest len(ring) messages, oldest at head once full
	head    int
}

// NewHub creates a new connection hub.
func NewHub(opts ...HubOption) *Hub {
	h := &Hub{
		connections: make(map[string]*Conn),
		rooms:       make(map[string]*hubRoom),
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// Register adds a connection to the hub.
func (h *Hub) Register(conn *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.connections[conn.ID] = conn
}

// Unregister removes a connection from the hub and all its rooms.
func (h *Hub) Unregister(conn *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()

	conn.mu.Lock()
	rooms := make([]string, 0, len(conn.rooms))
	for room := range conn.rooms {
		rooms = append(rooms, room)
	}
	conn.mu.Unlock()
	for _, room := range rooms {
		h.leaveLocked(room, conn)
	}

	conn.mu.Lock()
	// Set closed + close under conn.mu so a concurrent trySend cannot send on
	// the closed channel. Guard makes Unregister idempotent (no double-close).
	if !conn.closed {
		conn.closed = true
		close(conn.Send)
	}
	conn.mu.Unlock()

	delete(h.connections, conn.ID)
}

// Subscribe adds a connection to a room.
func (h *Hub) Subscribe(room string, conn *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()

	r := h.roomLocked(room)
	r.mu.Lock()
	r.members[conn.ID] = conn
	r.mu.Unlock()

	conn.mu.Lock()
	conn.rooms[room] = true
	conn.mu.Unlock()
}

// SubscribeFrom subscribes conn to room and returns the messages it missed:
// History(room, after), taken atomically with the subscription. Every message
// published after that point is delivered to conn.Send, so replay followed by
// live delivery has no gap and no duplicate. complete has the meaning it has
// for History; when it is false the client should be told to resynchronise
// (reload its state) rather than trust the replay.
//
// after is the last sequence number the client saw, or 0 for a client that
// has seen nothing.
func (h *Hub) SubscribeFrom(room string, conn *Conn, after uint64) (replay []Message, complete bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	r := h.roomLocked(room)
	r.mu.Lock()
	replay, complete = r.historyLocked(after)
	r.members[conn.ID] = conn
	r.mu.Unlock()

	conn.mu.Lock()
	conn.rooms[room] = true
	conn.mu.Unlock()
	return replay, complete
}

// Unsubscribe removes a connection from a room.
func (h *Hub) Unsubscribe(room string, conn *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.leaveLocked(room, conn)
}

// roomLocked returns room's state, creating it. h.mu must be held for
// writing.
func (h *Hub) roomLocked(room string) *hubRoom {
	r, ok := h.rooms[room]
	if !ok {
		r = &hubRoom{members: make(map[string]*Conn)}
		h.rooms[room] = r
	}
	return r
}

// leaveLocked removes conn from room and forgets the room once it is empty,
// unless it keeps history. h.mu must be held for writing.
func (h *Hub) leaveLocked(room string, conn *Conn) {
	if r, ok := h.rooms[room]; ok {
		r.mu.Lock()
		delete(r.members, conn.ID)
		if len(r.members) == 0 && h.history == 0 {
			delete(h.rooms, room)
		}
		r.mu.Unlock()
	}

	conn.mu.Lock()
	delete(conn.rooms, room)
	conn.mu.Unlock()
}

// DropRoom forgets a room: its history and sequence counter are discarded and
// its members are unsubscribed (they stay registered with the hub). A later
// Publish to the same name starts again from sequence number 1, so a client
// resuming from an older number is told its replay is incomplete.
func (h *Hub) DropRoom(room string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	r, ok := h.rooms[room]
	if !ok {
		return
	}
	r.mu.Lock()
	members := r.members
	r.members = make(map[string]*Conn)
	r.ring = nil
	delete(h.rooms, room)
	r.mu.Unlock()

	for _, c := range members {
		c.mu.Lock()
		delete(c.rooms, room)
		c.mu.Unlock()
	}
}

// lockRoom returns room's state with r.mu held, or nil if the room does not
// exist and create is false. r.mu is taken before h.mu is released, so the
// room cannot be removed from the hub while the caller holds it.
func (h *Hub) lockRoom(room string, create bool) *hubRoom {
	h.mu.RLock()
	r, ok := h.rooms[room]
	if ok {
		r.mu.Lock()
		h.mu.RUnlock()
		return r
	}
	h.mu.RUnlock()
	if !create {
		return nil
	}

	h.mu.Lock()
	r = h.roomLocked(room)
	r.mu.Lock()
	h.mu.Unlock()
	return r
}

// Publish sends one sequenced message to every member of room. It assigns
// the room's next sequence number, calls encode(seq) to build the bytes,
// records them in the room's history (WithHistory) and delivers them to each
// member's Send buffer without blocking (a full buffer drops the message and
// counts it in Conn.Dropped). It returns the assigned number.
//
// encode runs under the room's lock, so the numbers a room assigns are
// consecutive and every member receives the room's messages in seq order,
// however many goroutines publish at once. encode must therefore be quick and
// must not call back into the hub. The returned bytes are shared by every
// recipient and the history; do not modify them afterwards.
//
// Sequence numbers start at 1. A room's counter lasts as long as the room:
// with history enabled that is until DropRoom; without history, a room is
// forgotten when its last member leaves. Publishing to a room that does not
// exist without history has no one to deliver to and nothing to record, so it
// returns 0 without calling encode.
func (h *Hub) Publish(room string, encode func(seq uint64) []byte) uint64 {
	r := h.lockRoom(room, h.history > 0)
	if r == nil {
		return 0
	}
	defer r.mu.Unlock()

	r.seq++
	msg := Message{Seq: r.seq, Data: encode(r.seq)}
	if h.history > 0 {
		if len(r.ring) < h.history {
			r.ring = append(r.ring, msg)
		} else {
			r.ring[r.head] = msg
			r.head = (r.head + 1) % len(r.ring)
		}
	}
	for _, c := range r.members {
		c.trySend(msg.Data)
	}
	return msg.Seq
}

// History returns the room's recorded messages with Seq greater than after,
// oldest first. complete reports whether they are provably everything the
// room published after that number. It is false when messages after it have
// already left the ring (or history is off), and when after is beyond the
// room's latest number, which happens when the client's number came from
// before a process restart or a DropRoom. A room that does not exist has
// latest number 0.
func (h *Hub) History(room string, after uint64) (msgs []Message, complete bool) {
	r := h.lockRoom(room, false)
	if r == nil {
		return nil, after == 0
	}
	defer r.mu.Unlock()
	return r.historyLocked(after)
}

func (r *hubRoom) historyLocked(after uint64) ([]Message, bool) {
	if after > r.seq {
		return nil, false
	}
	// The ring holds seqs r.seq-len(r.ring)+1 .. r.seq, oldest at r.head.
	oldest := r.seq - uint64(len(r.ring)) + 1
	complete := after+1 >= oldest
	skip := 0
	if after >= oldest {
		skip = int(after - oldest + 1)
	}
	n := len(r.ring) - skip
	if n == 0 {
		return nil, complete
	}
	msgs := make([]Message, 0, n)
	for i := skip; i < len(r.ring); i++ {
		msgs = append(msgs, r.ring[(r.head+i)%len(r.ring)])
	}
	return msgs, complete
}

// Broadcast sends a message to all connections in a room. It is
// unsequenced and is not recorded in the room's history.
func (h *Hub) Broadcast(room string, msg []byte) {
	r := h.lockRoom(room, false)
	if r == nil {
		return
	}
	defer r.mu.Unlock()
	for _, c := range r.members {
		c.trySend(msg)
	}
}

// BroadcastAll sends a message to all connected clients. It is unsequenced
// and is not recorded in any history.
func (h *Hub) BroadcastAll(msg []byte) {
	h.mu.RLock()
	conns := make([]*Conn, 0, len(h.connections))
	for _, c := range h.connections {
		conns = append(conns, c)
	}
	h.mu.RUnlock()

	for _, c := range conns {
		c.trySend(msg)
	}
}

// ConnectionCount returns the total number of connections.
func (h *Hub) ConnectionCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.connections)
}

// RoomCount returns the number of connections in a room.
func (h *Hub) RoomCount(room string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if r, ok := h.rooms[room]; ok {
		return len(r.members)
	}
	return 0
}
