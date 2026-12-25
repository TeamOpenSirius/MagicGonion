package magicgonion

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// DefaultSendQueueSize is the per-connection outbound frame buffer size.
const DefaultSendQueueSize = 256

// ErrSendQueueFull is returned when a slow client's outbound send buffer is full.
var ErrSendQueueFull = errors.New("magicgonion: connection send queue full")

// ErrConnectionClosed is returned when attempting to send on a closed connection.
var ErrConnectionClosed = errors.New("magicgonion: connection closed")

// Connection represents a single connected StreamingHub client session.
type Connection struct {
	contextID string
	ctx       context.Context
	cancel    context.CancelFunc
	headers   metadata.MD
	stream    grpc.ServerStream

	sendCh    chan []byte
	closedCh  chan struct{}
	closeOnce sync.Once
	writeDone chan struct{}

	groupsMu sync.Mutex
	groups   map[*Group]struct{}

	itemsMu sync.RWMutex
	items   map[string]any
}

func newConnection(stream grpc.ServerStream, sendQueueSize int) *Connection {
	if sendQueueSize <= 0 {
		sendQueueSize = DefaultSendQueueSize
	}
	ctx, cancel := context.WithCancel(stream.Context())
	md, _ := metadata.FromIncomingContext(stream.Context())
	if md == nil {
		md = metadata.MD{}
	}
	c := &Connection{
		contextID: newUUIDv4(),
		ctx:       ctx,
		cancel:    cancel,
		headers:   md.Copy(),
		stream:    stream,
		sendCh:    make(chan []byte, sendQueueSize),
		closedCh:  make(chan struct{}),
		writeDone: make(chan struct{}),
		groups:    make(map[*Group]struct{}),
		items:     make(map[string]any),
	}
	go c.writeLoop()
	return c
}

// ContextID returns the unique UUID identifying this connection (equivalent to Context.ContextId).
func (c *Connection) ContextID() string { return c.contextID }

// Context returns a context cancelled when the client disconnects or Abort() is called.
func (c *Connection) Context() context.Context { return c.ctx }

// Headers returns a copy of the incoming gRPC request metadata headers.
func (c *Connection) Headers() metadata.MD { return c.headers }

// SetItem stores a connection-scoped key-value pair.
func (c *Connection) SetItem(key string, value any) {
	c.itemsMu.Lock()
	c.items[key] = value
	c.itemsMu.Unlock()
}

// GetItem retrieves a connection-scoped value stored via SetItem.
func (c *Connection) GetItem(key string) (any, bool) {
	c.itemsMu.RLock()
	v, ok := c.items[key]
	c.itemsMu.RUnlock()
	return v, ok
}

// Abort terminates the connection from the server side (equivalent to HttpContext.Abort()).
func (c *Connection) Abort() {
	c.close()
}

// EnqueueRaw queues a pre-encoded MessagePack frame for asynchronous delivery to the client.
// Never blocks other connections during group fan-out.
func (c *Connection) EnqueueRaw(frame []byte) error {
	select {
	case <-c.closedCh:
		return ErrConnectionClosed
	default:
	}
	select {
	case <-c.closedCh:
		return ErrConnectionClosed
	case c.sendCh <- frame:
		return nil
	default:
		return ErrSendQueueFull
	}
}

// SendResponse encodes and queues a [messageId, methodId, result] response frame.
func (c *Connection) SendResponse(messageID, methodID int32, result any) error {
	frame, err := EncodeResponse(messageID, methodID, result)
	if err != nil {
		return err
	}
	return c.EnqueueRaw(frame)
}

// SendError encodes and queues a [messageId, statusCode, detail, message] error frame.
func (c *Connection) SendError(messageID, statusCode int32, detail, message string) error {
	frame, err := EncodeError(messageID, statusCode, detail, message)
	if err != nil {
		return err
	}
	return c.EnqueueRaw(frame)
}

// Push encodes and queues a [FNV1A32(methodName), encodedArgs] server-push event to this connection.
func (c *Connection) Push(methodName string, args ...any) error {
	frame, err := EncodeBroadcastArgs(FNV1A32(methodName), args...)
	if err != nil {
		return err
	}
	return c.EnqueueRaw(frame)
}

func (c *Connection) writeLoop() {
	defer close(c.writeDone)
	for {
		select {
		case <-c.closedCh:
			return
		case frame := <-c.sendCh:
			if err := c.stream.SendMsg(&RawFrame{Data: frame}); err != nil {
				c.close()
				return
			}
		}
	}
}

func (c *Connection) trackGroup(g *Group) {
	c.groupsMu.Lock()
	c.groups[g] = struct{}{}
	c.groupsMu.Unlock()
}

func (c *Connection) untrackGroup(g *Group) {
	c.groupsMu.Lock()
	delete(c.groups, g)
	c.groupsMu.Unlock()
}

func (c *Connection) leaveAllGroups() {
	c.groupsMu.Lock()
	groups := make([]*Group, 0, len(c.groups))
	for g := range c.groups {
		groups = append(groups, g)
	}
	clear(c.groups)
	c.groupsMu.Unlock()

	for _, g := range groups {
		g.removeByID(c.contextID)
	}
}

func (c *Connection) close() {
	c.closeOnce.Do(func() {
		close(c.closedCh)
		c.cancel()
	})
}

func (c *Connection) shutdown() {
	c.close()
	<-c.writeDone
	c.leaveAllGroups()
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
