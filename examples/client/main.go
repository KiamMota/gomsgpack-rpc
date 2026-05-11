package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/gomsgpack-rpc/gomsgpack-rpc/msgpackrpc"
)

func main() {
	ctx := context.Background()

	// ── 1. Basic synchronous call ─────────────────────────────────────────────
	fmt.Println("=== 1. Synchronous Call ===")

	client, err := msgpackrpc.Dial(":9000", msgpackrpc.ClientOptions{
		NotifyHandler: func(method string, params []interface{}) {
			fmt.Printf("[client notify] %s: %v\n", method, params)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	var sum int
	if err := client.Call(ctx, "math.add", &sum, 3, 4); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("math.add(3, 4) = %d\n", sum)

	// ── 2. Struct params / struct result ──────────────────────────────────────
	fmt.Println("\n=== 2. Struct Params ===")

	type AddResult struct {
		Sum int `msgpack:"sum"`
	}
	var result AddResult
	if err := client.Call(ctx, "math.addStruct", &result, map[string]interface{}{
		"a": 10, "b": 20,
	}); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("math.addStruct({a:10, b:20}) = %+v\n", result)

	// ── 3. No-param call ──────────────────────────────────────────────────────
	fmt.Println("\n=== 3. No-Param Call ===")

	var info map[string]interface{}
	if err := client.Call(ctx, "system.info", &info); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("system.info() = %v\n", info)

	// ── 4. Context timeout ────────────────────────────────────────────────────
	fmt.Println("\n=== 4. Context Timeout ===")

	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var echoed string
	if err := client.Call(tctx, "string.echo", &echoed, "hello world"); err != nil {
		log.Fatalf("unexpected error: %v", err)
	}
	fmt.Printf("string.echo = %q\n", echoed)

	// ── 5. Async (Go) calls ───────────────────────────────────────────────────
	fmt.Println("\n=== 5. Async Calls (Go) ===")

	var (
		r1, r2 int
		wg     sync.WaitGroup
	)
	wg.Add(2)
	call1 := client.Go("math.add", make(chan *msgpackrpc.Call, 1), &r1, 1, 1)
	call2 := client.Go("math.add", make(chan *msgpackrpc.Call, 1), &r2, 5, 5)

	go func() {
		defer wg.Done()
		c := (<-call1.(*msgpackrpc.Call).Done)
		if c.Err != nil {
			log.Println("call1 error:", c.Err)
		}
		fmt.Printf("async add(1,1) = %d\n", r1)
	}()
	go func() {
		defer wg.Done()
		c := (<-call2.(*msgpackrpc.Call).Done)
		if c.Err != nil {
			log.Println("call2 error:", c.Err)
		}
		fmt.Printf("async add(5,5) = %d\n", r2)
	}()
	wg.Wait()

	// ── 6. Notification (fire-and-forget) ─────────────────────────────────────
	fmt.Println("\n=== 6. Notification ===")

	if err := client.Notify("log.event", "user_login", map[string]interface{}{
		"user": "alice", "ip": "127.0.0.1",
	}); err != nil {
		log.Fatal(err)
	}
	fmt.Println("notification sent")

	// ── 7. Connection Pool ────────────────────────────────────────────────────
	fmt.Println("\n=== 7. Pool ===")

	pool := msgpackrpc.NewPool(":9000", 4)
	defer pool.Close()

	var poolSum int
	if err := pool.Call(ctx, "math.add", &poolSum, 100, 200); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("pool math.add(100, 200) = %d\n", poolSum)
}
