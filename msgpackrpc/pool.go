package msgpackrpc

import (
	"context"
	"fmt"
	"sync"
)

// Pool manages a pool of *Client connections to the same address.
// Use it when you need high-throughput concurrent calls from a single process.
type Pool struct {
	addr    string
	opts    ClientOptions
	mu      sync.Mutex
	idle    []*Client
	maxIdle int
}

// NewPool creates a Pool that maintains up to maxIdle idle connections.
func NewPool(addr string, maxIdle int, opts ...ClientOptions) *Pool {
	opt := ClientOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	if maxIdle <= 0 {
		maxIdle = 4
	}
	return &Pool{addr: addr, opts: opt, maxIdle: maxIdle}
}

// Call borrows a client, makes a call, and returns the client to the pool.
func (p *Pool) Call(ctx context.Context, method string, reply interface{}, args ...interface{}) error {
	c, err := p.get()
	if err != nil {
		return err
	}
	callErr := c.Call(ctx, method, reply, args...)
	if callErr != nil && callErr == ErrClosed {
		// Don't return broken connections.
		_ = c.Close()
		return callErr
	}
	p.put(c)
	return callErr
}

// Notify borrows a client, sends a notification, and returns the client.
func (p *Pool) Notify(method string, args ...interface{}) error {
	c, err := p.get()
	if err != nil {
		return err
	}
	notifyErr := c.Notify(method, args...)
	if notifyErr != nil {
		_ = c.Close()
		return notifyErr
	}
	p.put(c)
	return nil
}

// Close drains and closes all idle connections.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.idle {
		_ = c.Close()
	}
	p.idle = nil
}

func (p *Pool) get() (*Client, error) {
	p.mu.Lock()
	n := len(p.idle)
	if n > 0 {
		c := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()

	c, err := Dial(p.addr, p.opts)
	if err != nil {
		return nil, fmt.Errorf("pool dial: %w", err)
	}
	return c, nil
}

func (p *Pool) put(c *Client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle) >= p.maxIdle {
		_ = c.Close()
		return
	}
	p.idle = append(p.idle, c)
}
