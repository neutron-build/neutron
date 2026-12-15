package neutronrealtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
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

	// Created on first use (see lanesLocked), so a Conn not built by
	// NewConn still works.
	control  chan []byte   // SendControl's lane; never closed
	closeReq chan wsClose  // CloseWith's request; never closed
	gone     chan struct{} // closed by Unregister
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

// controlBuffer is the capacity of a connection's SendControl lane.
const controlBuffer = 16

// ErrConnClosed is returned by SendControl and CloseWith once the connection
// has been unregistered.
var ErrConnClosed = errors.New("neutronrealtime: connection is closed")

// lanesLocked returns the control lane, the close request and the gone
// signal, creating them on first use. c.mu must be held.
func (c *Conn) lanesLocked() (chan []byte, chan wsClose, chan struct{}) {
	if c.gone == nil {
		c.control = make(chan []byte, controlBuffer)
		c.closeReq = make(chan wsClose, 1)
		c.gone = make(chan struct{})
		if c.closed {
			close(c.gone)
		}
	}
	return c.control, c.closeReq, c.gone
}

func (c *Conn) lanes() (chan []byte, chan wsClose, chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lanesLocked()
}

// SendControl queues msg on the connection's control lane: a reply that must
// reach this client even while its Send buffer is full, such as an
// acknowledgement, an error or a "messages were dropped" notice. It is never
// dropped and never counted in Dropped. The WebSocket handlers in this
// package write the control lane before anything waiting in Send, and flush
// it, then Send, before a close requested by OnMessage or CloseWith.
//
// The lane holds a few messages. When it is full, SendControl waits for room
// until ctx is done (returning ctx.Err()) or the connection is unregistered
// (returning ErrConnClosed); a client that stops reading is disconnected
// after WebSocketOptions.WriteTimeout, so the wait is bounded. A nil error
// means msg was queued, not that the client has read it.
//
// The control lane is drained only by this package's WebSocket handlers,
// once OnConnect has returned: in OnConnect, more than a few SendControl
// calls wait for ctx. On a Conn served by another transport, use TrySend.
func (c *Conn) SendControl(ctx context.Context, msg []byte) error {
	control, _, gone := c.lanes()
	select {
	case <-gone:
		return ErrConnClosed
	default:
	}
	select {
	case control <- msg:
		return nil
	case <-gone:
		return ErrConnClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CloseWith asks the WebSocket handler serving this connection to close it
// with a status code and reason (RFC 6455 §7.4), for example
// ClosePolicyViolation when a session is revoked. It may be called from any
// goroutine and does not wait: the handler first writes what is already
// queued (control lane, then Send, bounded by WriteTimeout), then sends the
// close frame and ends the connection, running OnClose as usual. A reason
// longer than a close frame allows is truncated.
//
// code must be one an endpoint may send: 1000–1003, 1007–1014 or
// 3000–4999. CloseWith returns ErrConnClosed once the connection has been
// unregistered; a second request while one is pending is ignored. A
// connection whose WebSocketConn is not a StatusCloser is closed without a
// code. Only this package's WebSocket handlers act on the request.
func (c *Conn) CloseWith(code int, reason string) error {
	if !validCloseCode(code) {
		return fmt.Errorf("neutronrealtime: %d is not a close code an endpoint may send", code)
	}
	_, closeReq, gone := c.lanes()
	select {
	case <-gone:
		return ErrConnClosed
	default:
	}
	select {
	case closeReq <- wsClose{code, reason}:
	default: // a close is already pending
	}
	return nil
}

// validCloseCode reports whether an endpoint may send code in a close frame
// (RFC 6455 §7.4.1 and the IANA registry): 1004, 1005, 1006 and 1015 are
// reserved, and 1016–2999 are not assigned.
func validCloseCode(code int) bool {
	switch {
	case code >= 1000 && code <= 1003, code >= 1007 && code <= 1014:
		return true
	case code >= 3000 && code <= 4999:
		return true
	}
	return false
}

// NewConn creates a new connection.
func NewConn(id string, bufSize int) *Conn {
	return &Conn{
		ID:    id,
		Send:  make(chan []byte, bufSize),
		rooms: make(map[string]bool),
	}
}

// Message is one entry of a room's history: the bytes Publish recorded at
// position (Epoch, Seq).
type Message struct {
	Epoch string
	Seq   uint64
	Data  []byte
}

// Cursor returns the message's position, the value a client that has seen it
// resumes from.
func (m Message) Cursor() Cursor { return Cursor{Epoch: m.Epoch, Seq: m.Seq} }

// Cursor is a position in a room's sequence: the last message a client has
// seen, which it hands back to resume (History, SubscribeFrom).
//
// Sequence numbers alone are not enough to resume from. They restart at 1
// when the process restarts and after DropRoom, and each replica behind a
// load balancer numbers its own rooms, so a number from an earlier or
// another incarnation of a room can be within the current one's range and
// name different messages. Epoch identifies the incarnation: a random value
// chosen when the hub creates the room's state. A cursor whose epoch differs
// from the room's current one is never resumed from; the hub reports the
// replay incomplete and the client reloads its state.
//
// The zero Cursor means "has seen nothing" and resumes from the start of the
// current incarnation. A client that loads the room's state from elsewhere
// (a database) takes Hub.Latest at the same time and resumes from that.
type Cursor struct {
	Epoch string
	Seq   uint64
}

// String encodes c as "epoch:seq", for example as an SSE event ID; the zero
// Cursor encodes as "". ParseCursor reverses it.
func (c Cursor) String() string {
	if c == (Cursor{}) {
		return ""
	}
	return c.Epoch + ":" + strconv.FormatUint(c.Seq, 10)
}

// ParseCursor parses a Cursor written by Cursor.String. The empty string is
// the zero Cursor. The input usually comes from a client (Last-Event-ID), so
// anything else that does not parse is an error; treat it as a cursor that
// cannot be resumed from.
func ParseCursor(s string) (Cursor, error) {
	if s == "" {
		return Cursor{}, nil
	}
	epoch, num, ok := strings.Cut(s, ":")
	if !ok || epoch == "" {
		return Cursor{}, errors.New("neutronrealtime: cursor is not epoch:seq")
	}
	seq, err := strconv.ParseUint(num, 10, 64)
	if err != nil {
		return Cursor{}, errors.New("neutronrealtime: cursor sequence is not a number")
	}
	return Cursor{Epoch: epoch, Seq: seq}, nil
}

// newEpoch returns a random room incarnation identifier: 16 hex digits, so
// it never contains the ':' that Cursor.String uses as a separator.
func newEpoch() string {
	var b [8]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read does not fail (Go 1.24+)
	return hex.EncodeToString(b[:])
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
// A room carries a sequence counter and an epoch (see Cursor). Publish
// numbers each message it sends, and, with WithHistory, records it so a
// reconnecting client can resume from the last position it saw. Broadcast and BroadcastAll stay unsequenced and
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
	epoch   string    // this incarnation of the room (Cursor.Epoch)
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
		if conn.gone != nil {
			close(conn.gone)
		}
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
// after is the position of the last message the client saw, or the zero
// Cursor for a client that has seen nothing.
func (h *Hub) SubscribeFrom(room string, conn *Conn, after Cursor) (replay []Message, complete bool) {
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
		r = &hubRoom{members: make(map[string]*Conn), epoch: newEpoch()}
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
// Publish to the same name starts a new incarnation with a new epoch, from
// sequence number 1, so a client resuming from a cursor of the old one is
// told its replay is incomplete.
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
// the room's next position, calls encode(pos) to build the bytes, records
// them in the room's history (WithHistory) and delivers them to each
// member's Send buffer without blocking (a full buffer drops the message and
// counts it in Conn.Dropped). It returns the assigned position. Put
// pos.String() (or both its fields) in the bytes, so the client can hand the
// position back to resume.
//
// encode runs under the room's lock, so the numbers a room assigns are
// consecutive and every member receives the room's messages in seq order,
// however many goroutines publish at once. encode must therefore be quick and
// must not call back into the hub. The returned bytes are shared by every
// recipient and the history; do not modify them afterwards.
//
// Sequence numbers start at 1 in each incarnation of a room. An incarnation
// lasts as long as the room's state: with history enabled that is until
// DropRoom; without history, a room is forgotten when its last member
// leaves. Publishing to a room that does not exist without history has no
// one to deliver to and nothing to record, so it returns the zero Cursor
// without calling encode.
func (h *Hub) Publish(room string, encode func(pos Cursor) []byte) Cursor {
	r := h.lockRoom(room, h.history > 0)
	if r == nil {
		return Cursor{}
	}
	defer r.mu.Unlock()

	r.seq++
	pos := Cursor{Epoch: r.epoch, Seq: r.seq}
	msg := Message{Epoch: r.epoch, Seq: r.seq, Data: encode(pos)}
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
	return pos
}

// Latest returns the position of the room's latest message: where a client
// that loads the room's state now, from wherever the application keeps it,
// resumes from. With history enabled it creates the room's state if there is
// none, so the cursor carries the epoch that a later DropRoom or restart
// will invalidate. Without history, a room that does not exist has the zero
// Cursor.
func (h *Hub) Latest(room string) Cursor {
	r := h.lockRoom(room, h.history > 0)
	if r == nil {
		return Cursor{}
	}
	defer r.mu.Unlock()
	return Cursor{Epoch: r.epoch, Seq: r.seq}
}

// History returns the room's recorded messages after the position after,
// oldest first. complete reports whether they are provably everything the
// room published after it. It is false when:
//
//   - after belongs to another incarnation of the room (its Epoch differs):
//     the process restarted, the client was served by another replica, or
//     the room was dropped. No messages are returned.
//   - after has a sequence number but no epoch, or one beyond the room's
//     latest: it cannot be placed in this incarnation. No messages are
//     returned.
//   - messages after it have already left the ring, or history is off. What
//     is left is returned.
//
// The zero Cursor reads from the start of the current incarnation. A room
// that does not exist has had nothing published.
func (h *Hub) History(room string, after Cursor) (msgs []Message, complete bool) {
	r := h.lockRoom(room, false)
	if r == nil {
		return nil, after == (Cursor{})
	}
	defer r.mu.Unlock()
	return r.historyLocked(after)
}

func (r *hubRoom) historyLocked(pos Cursor) ([]Message, bool) {
	if pos.Epoch != r.epoch && pos != (Cursor{}) {
		return nil, false
	}
	after := pos.Seq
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
