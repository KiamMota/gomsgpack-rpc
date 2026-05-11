package msgpackrpc

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// Call holds the state of an in-flight or completed RPC call.
type Call struct {
	Method string
	Args   []interface{}
	Reply  interface{} // populated on completion
	Err    error
	Done   chan *Call // receives *Call when complete
}

// ClientOptions configures a Client.
type ClientOptions struct {
	// NotifyHandler, if set, is called for unsolicited notifications received
	// from the server.
	NotifyHandler func(method string, params []interface{})
}

// Client is a msgpack-rpc client over a single connection.
// It supports synchronous calls, async (Go) calls, and one-way notifications.
type Client struct {
	conn   io.ReadWriteCloser
	codec  *codec
	opts   ClientOptions
	nextID uint32

	mu      sync.Mutex // protects pending
	pending map[uint32]*Call

	writeMu sync.Mutex // one writer at a time
	closed  chan struct{}
	once    sync.Once
	closeErr error
}

// NewClient creates a Client over an existing connection.
func NewClient(conn io.ReadWriteCloser, opts ...ClientOptions) *Client {
	opt := ClientOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	c := &Client{
		conn:    conn,
		codec:   newCodec(conn, conn),
		opts:    opt,
		pending: make(map[uint32]*Call),
		closed:  make(chan struct{}),
	}
	go c.readLoop()
	return c
}

// Dial connects to addr and returns a ready Client.
func Dial(addr string, opts ...ClientOptions) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("gomsgpack-rpc: dial %s: %w", addr, err)
	}
	return NewClient(conn, opts...), nil
}

// Call performs a synchronous RPC call. It blocks until the response arrives
// or ctx is cancelled.
//
//	var sum int
//	err := client.Call(ctx, "math.add", &sum, 1, 2)
func (c *Client) Call(ctx context.Context, method string, reply interface{}, args ...interface{}) error {
	call := c.Go(method, make(chan *Call, 1), reply, args...)
	select {
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, call.(*Call).Done) // remove from pending
		c.mu.Unlock()
		return fmt.Errorf("%w: %v", ErrTimeout, ctx.Err())
	case done := <-call.(*Call).Done:
		return done.Err
	}
}

// Go starts an asynchronous RPC call and returns a *Call immediately.
// When the call completes, *Call is sent to done (which must be buffered).
//
//	call := client.Go("math.add", make(chan *Call, 1), &reply, 1, 2)
//	// ... do other work ...
//	result := <-call.Done
func (c *Client) Go(method string, done chan *Call, reply interface{}, args ...interface{}) interface{} {
	if done == nil {
		done = make(chan *Call, 1)
	}
	call := &Call{
		Method: method,
		Args:   args,
		Reply:  reply,
		Done:   done,
	}

	id := atomic.AddUint32(&c.nextID, 1)

	c.mu.Lock()
	if isClosed(c.closed) {
		c.mu.Unlock()
		call.Err = ErrClosed
		done <- call
		return call
	}
	c.pending[id] = call
	c.mu.Unlock()

	params := args
	if params == nil {
		params = []interface{}{}
	}

	c.writeMu.Lock()
	err := c.codec.writeRequest(&Request{
		MsgID:  id,
		Method: method,
		Params: params,
	})
	c.writeMu.Unlock()

	if err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		call.Err = err
		done <- call
	}
	return call
}

// Notify sends a fire-and-forget notification (no response expected).
func (c *Client) Notify(method string, args ...interface{}) error {
	if isClosed(c.closed) {
		return ErrClosed
	}
	params := args
	if params == nil {
		params = []interface{}{}
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.codec.writeNotification(&Notification{
		Method: method,
		Params: params,
	})
}

// Close closes the underlying connection.
func (c *Client) Close() error {
	c.once.Do(func() {
		close(c.closed)
		c.closeErr = c.conn.Close()
		// Drain pending calls with ErrClosed.
		c.mu.Lock()
		for id, call := range c.pending {
			call.Err = ErrClosed
			call.Done <- call
			delete(c.pending, id)
		}
		c.mu.Unlock()
	})
	return c.closeErr
}

// ── internal read loop ────────────────────────────────────────────────────────

func (c *Client) readLoop() {
	for {
		msg, err := c.codec.readMessage()
		if err != nil {
			if !isClosed(c.closed) {
				c.Close()
			}
			return
		}
		switch m := msg.(type) {
		case *Response:
			c.handleResponse(m)
		case *Notification:
			if c.opts.NotifyHandler != nil {
				go c.opts.NotifyHandler(m.Method, m.Params)
			}
		}
	}
}

func (c *Client) handleResponse(resp *Response) {
	c.mu.Lock()
	call, ok := c.pending[resp.MsgID]
	if ok {
		delete(c.pending, resp.MsgID)
	}
	c.mu.Unlock()

	if !ok {
		return // unexpected msgid, ignore
	}

	if resp.Error != nil {
		call.Err = fmt.Errorf("rpc error: %v", resp.Error)
	} else if call.Reply != nil && resp.Result != nil {
		// Try to decode result into the reply pointer.
		encoded, err := marshal(resp.Result)
		if err != nil {
			call.Err = fmt.Errorf("gomsgpack-rpc: marshal result: %w", err)
		} else if err := unmarshal(encoded, call.Reply); err != nil {
			call.Err = fmt.Errorf("gomsgpack-rpc: unmarshal result into %T: %w", call.Reply, err)
		}
	}

	call.Done <- call
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
