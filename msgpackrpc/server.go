package msgpackrpc

import (
	"context"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
)

// ServerOptions configures the Server.
type ServerOptions struct {
	// Logger is used for internal diagnostics. Defaults to the standard logger.
	Logger *log.Logger

	// MaxConcurrent limits concurrent in-flight requests per connection (0 = unlimited).
	MaxConcurrent int

	// ConnContext, if set, is called for each new connection and can inject
	// values into the connection's root context.
	ConnContext func(ctx context.Context, conn net.Conn) context.Context
}

// Server accepts TCP connections and dispatches msgpack-rpc requests.
type Server struct {
	dispatcher *Dispatcher
	opts       ServerOptions
	listener   net.Listener
	wg         sync.WaitGroup
	quit       chan struct{}
	once       sync.Once
}

// NewServer creates a Server backed by the given Dispatcher.
func NewServer(d *Dispatcher, opts ...ServerOptions) *Server {
	opt := ServerOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.Logger == nil {
		opt.Logger = log.Default()
	}
	return &Server{
		dispatcher: d,
		opts:       opt,
		quit:       make(chan struct{}),
	}
}

// Serve accepts connections from ln and serves each in a goroutine.
func (s *Server) Serve(ln net.Listener) error {
	s.listener = ln
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil
			default:
				return err
			}
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serveConn(conn)
		}()
	}
}

// ListenAndServe binds addr and starts serving.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.opts.Logger.Printf("gomsgpack-rpc: listening on %s", ln.Addr())
	return s.Serve(ln)
}

// Close shuts down the server gracefully.
func (s *Server) Close() error {
	var err error
	s.once.Do(func() {
		close(s.quit)
		if s.listener != nil {
			err = s.listener.Close()
		}
	})
	s.wg.Wait()
	return err
}

// ServeConn serves a single already-established connection. Useful for testing
// or non-TCP transports (e.g. Unix sockets, TLS, pipes).
func (s *Server) ServeConn(conn io.ReadWriteCloser) {
	s.serveConn(conn)
}

// ── internal ──────────────────────────────────────────────────────────────────

func (s *Server) serveConn(conn io.ReadWriteCloser) {
	defer conn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if nc, ok := conn.(net.Conn); ok && s.opts.ConnContext != nil {
		ctx = s.opts.ConnContext(ctx, nc)
	}

	c := newCodec(conn, conn)

	var sem chan struct{}
	if s.opts.MaxConcurrent > 0 {
		sem = make(chan struct{}, s.opts.MaxConcurrent)
	}

	var writeMu sync.Mutex // protect encoder from concurrent writes
	var inFlight sync.WaitGroup

	for {
		msg, err := c.readMessage()
		if err != nil {
			select {
			case <-s.quit:
			default:
				if err != io.EOF {
					s.opts.Logger.Printf("gomsgpack-rpc: read error: %v", err)
				}
			}
			break
		}

		switch m := msg.(type) {
		case *Request:
			if sem != nil {
				sem <- struct{}{}
			}
			inFlight.Add(1)
			go func(req *Request) {
				defer inFlight.Done()
				if sem != nil {
					defer func() { <-sem }()
				}
				result, rpcErr := s.dispatcher.Dispatch(ctx, req.Method, req.Params)
				resp := &Response{MsgID: req.MsgID, Result: result}
				if rpcErr != nil {
					resp.Error = rpcErr.Error()
					resp.Result = nil
				}
				writeMu.Lock()
				if werr := c.writeResponse(resp); werr != nil {
					s.opts.Logger.Printf("gomsgpack-rpc: write error: %v", werr)
				}
				writeMu.Unlock()
			}(m)

		case *Notification:
			s.dispatcher.DispatchNotify(ctx, m.Method, m.Params)
		}
	}

	inFlight.Wait()
}

// ── convenience ───────────────────────────────────────────────────────────────

// ListenAndServeFunc is a one-liner that registers handlers and starts serving.
//
//	msgpackrpc.ListenAndServeFunc(":9000", map[string]interface{}{
//	    "add": func(a, b int) (int, error) { return a + b, nil },
//	})
func ListenAndServeFunc(addr string, methods map[string]interface{}, opts ...ServerOptions) error {
	d := NewDispatcher()
	for name, fn := range methods {
		if err := d.Register(name, fn); err != nil {
			return err
		}
	}
	return NewServer(d, opts...).ListenAndServe(addr)
}

// activeConns tracks open connections (exported for metrics).
var activeConns int64

func incConns() { atomic.AddInt64(&activeConns, 1) }
func decConns() { atomic.AddInt64(&activeConns, -1) }

// ActiveConns returns the number of currently open server connections.
func ActiveConns() int64 { return atomic.LoadInt64(&activeConns) }
