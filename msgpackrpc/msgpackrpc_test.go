package msgpackrpc_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/gomsgpack-rpc/gomsgpack-rpc/msgpackrpc"
)

// ── helpers ───────────────────────────────────────────────────────────────────

func startTestServer(t *testing.T, d *msgpackrpc.Dispatcher) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := msgpackrpc.NewServer(d)
	go srv.Serve(ln) //nolint:errcheck
	return ln.Addr().String(), func() { srv.Close() }
}

func dialTest(t *testing.T, addr string) *msgpackrpc.Client {
	t.Helper()
	c, err := msgpackrpc.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// ── tests ─────────────────────────────────────────────────────────────────────

func TestSimpleAdd(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	must(t, d.Register("add", func(a, b int) (int, error) { return a + b, nil }))

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	var result int
	if err := client.Call(context.Background(), "add", &result, 3, 7); err != nil {
		t.Fatal(err)
	}
	if result != 10 {
		t.Fatalf("want 10, got %d", result)
	}
}

func TestContextCall(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	must(t, d.Register("echo", func(s string) (string, error) { return s, nil }))

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var out string
	if err := client.Call(ctx, "echo", &out, "hello"); err != nil {
		t.Fatal(err)
	}
	if out != "hello" {
		t.Fatalf("want 'hello', got %q", out)
	}
}

func TestMethodNotFound(t *testing.T) {
	d := msgpackrpc.NewDispatcher()

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	err := client.Call(context.Background(), "nonexistent", nil)
	if err == nil {
		t.Fatal("expected error for missing method")
	}
}

func TestNotification(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	got := make(chan string, 1)
	d.RegisterNotify("ping", func(_ context.Context, params []interface{}) {
		if len(params) > 0 {
			if s, ok := params[0].(string); ok {
				got <- s
			}
		}
	})

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	if err := client.Notify("ping", "pong"); err != nil {
		t.Fatal(err)
	}

	select {
	case v := <-got:
		if v != "pong" {
			t.Fatalf("want 'pong', got %q", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for notification")
	}
}

func TestMiddlewareRecovery(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	d.Use(msgpackrpc.Recovery())
	must(t, d.Register("panic", func() (string, error) {
		panic("boom")
	}))

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	err := client.Call(context.Background(), "panic", nil)
	if err == nil {
		t.Fatal("expected error from panic recovery")
	}
}

func TestStructParams(t *testing.T) {
	type Point struct {
		X float64 `msgpack:"x"`
		Y float64 `msgpack:"y"`
	}
	type Distance struct {
		D float64 `msgpack:"d"`
	}

	d := msgpackrpc.NewDispatcher()
	must(t, d.Register("distance", func(p Point) (Distance, error) {
		return Distance{D: p.X*p.X + p.Y*p.Y}, nil // simplified
	}))

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	var res Distance
	err := client.Call(context.Background(), "distance", &res, map[string]interface{}{
		"x": 3.0, "y": 4.0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.D != 25.0 {
		t.Fatalf("want 25.0, got %f", res.D)
	}
}

func TestConcurrentCalls(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	must(t, d.Register("mul", func(a, b int) (int, error) { return a * b, nil }))

	addr, stop := startTestServer(t, d)
	defer stop()

	client := dialTest(t, addr)
	defer client.Close()

	const N = 50
	done := make([]chan *msgpackrpc.Call, N)
	results := make([]int, N)

	for i := 0; i < N; i++ {
		done[i] = make(chan *msgpackrpc.Call, 1)
		client.Go("mul", done[i], &results[i], i, 2)
	}
	for i := 0; i < N; i++ {
		c := <-done[i]
		if c.Err != nil {
			t.Fatalf("call %d: %v", i, c.Err)
		}
		if results[i] != i*2 {
			t.Fatalf("call %d: want %d, got %d", i, i*2, results[i])
		}
	}
}

func TestPool(t *testing.T) {
	d := msgpackrpc.NewDispatcher()
	must(t, d.Register("add", func(a, b int) (int, error) { return a + b, nil }))

	addr, stop := startTestServer(t, d)
	defer stop()

	pool := msgpackrpc.NewPool(addr, 4)
	defer pool.Close()

	var result int
	if err := pool.Call(context.Background(), "add", &result, 5, 3); err != nil {
		t.Fatal(err)
	}
	if result != 8 {
		t.Fatalf("want 8, got %d", result)
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
