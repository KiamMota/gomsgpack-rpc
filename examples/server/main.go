package main

import (
	"context"
	"fmt"
	"log"

	"github.com/gomsgpack-rpc/gomsgpack-rpc/msgpackrpc"
)

// ── Domain types ──────────────────────────────────────────────────────────────

type AddArgs struct {
	A int `msgpack:"a"`
	B int `msgpack:"b"`
}

type AddResult struct {
	Sum int `msgpack:"sum"`
}

// ── Handlers ──────────────────────────────────────────────────────────────────

// math.add — takes two individual ints, returns their sum.
func add(ctx context.Context, a, b int) (int, error) {
	return a + b, nil
}

// math.addStruct — takes a struct, returns a struct.
func addStruct(ctx context.Context, args AddArgs) (AddResult, error) {
	return AddResult{Sum: args.A + args.B}, nil
}

// string.echo — echoes the input string.
func echo(ctx context.Context, s string) (string, error) {
	return s, nil
}

// system.info — returns server info (no params).
func sysInfo(ctx context.Context) (map[string]interface{}, error) {
	return map[string]interface{}{
		"name":    "example-server",
		"version": "1.0.0",
	}, nil
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	d := msgpackrpc.NewDispatcher()

	// Attach middleware (applied to every request).
	d.Use(
		msgpackrpc.Recovery(),
		msgpackrpc.Logger(log.Default()),
	)

	// Register typed handlers — the dispatcher uses reflection to convert params.
	must(d.Register("math.add", add))
	must(d.Register("math.addStruct", addStruct))
	must(d.Register("string.echo", echo))
	must(d.Register("system.info", sysInfo))

	// Register a notification handler (fire-and-forget — no response).
	d.RegisterNotify("log.event", func(ctx context.Context, params []interface{}) {
		fmt.Printf("[notify] log.event: %v\n", params)
	})

	srv := msgpackrpc.NewServer(d, msgpackrpc.ServerOptions{
		MaxConcurrent: 64,
	})

	log.Println("Starting server on :9000")
	if err := srv.ListenAndServe(":9000"); err != nil {
		log.Fatal(err)
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
