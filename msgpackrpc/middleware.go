package msgpackrpc

import (
	"context"
	"fmt"
	"log"
	"time"
)

// ── Built-in middleware ───────────────────────────────────────────────────────

// Recovery catches panics in handlers and converts them to RPC errors.
//
//	d.Use(msgpackrpc.Recovery())
func Recovery() MiddlewareFunc {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, params []interface{}) (result interface{}, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = &RPCError{Code: -32603, Message: fmt.Sprintf("internal panic: %v", r)}
				}
			}()
			return next(ctx, params)
		}
	}
}

// Logger logs method name, duration, and any error using the provided logger.
//
//	d.Use(msgpackrpc.Logger(log.Default()))
func Logger(l *log.Logger) MiddlewareFunc {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, params []interface{}) (interface{}, error) {
			method := MethodFromContext(ctx)
			start := time.Now()
			result, err := next(ctx, params)
			if err != nil {
				l.Printf("[rpc] %-30s %s  ERROR: %v", method, time.Since(start), err)
			} else {
				l.Printf("[rpc] %-30s %s  OK", method, time.Since(start))
			}
			return result, err
		}
	}
}

// Timeout wraps each handler call with a deadline.
//
//	d.Use(msgpackrpc.Timeout(5 * time.Second))
func Timeout(d time.Duration) MiddlewareFunc {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, params []interface{}) (interface{}, error) {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, params)
		}
	}
}

// ── Context keys ──────────────────────────────────────────────────────────────

type contextKey int

const (
	methodKey contextKey = iota
	connKey
)

// WithMethod stores the current method name in ctx (used by the server loop).
func WithMethod(ctx context.Context, method string) context.Context {
	return context.WithValue(ctx, methodKey, method)
}

// MethodFromContext retrieves the current method name from ctx.
func MethodFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(methodKey).(string); ok {
		return v
	}
	return ""
}
