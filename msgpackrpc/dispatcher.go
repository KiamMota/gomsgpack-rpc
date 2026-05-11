package msgpackrpc

import (
	"context"
	"fmt"
	"reflect"
	"sync"
)

// HandlerFunc is the low-level handler signature used internally and by
// middleware. It receives the raw params slice and returns (result, error).
type HandlerFunc func(ctx context.Context, params []interface{}) (interface{}, error)

// MiddlewareFunc wraps a HandlerFunc to add cross-cutting behaviour
// (logging, auth, tracing, etc.).
//
//	func Logger(next HandlerFunc) HandlerFunc {
//	    return func(ctx context.Context, params []interface{}) (interface{}, error) {
//	        log.Println("call")
//	        return next(ctx, params)
//	    }
//	}
type MiddlewareFunc func(next HandlerFunc) HandlerFunc

// NotifyHandler is a fire-and-forget handler for notifications.
type NotifyHandler func(ctx context.Context, params []interface{})

// Dispatcher maps method names to handlers and applies middleware.
type Dispatcher struct {
	mu          sync.RWMutex
	handlers    map[string]HandlerFunc
	notifiers   map[string]NotifyHandler
	middlewares []MiddlewareFunc
}

// NewDispatcher creates a new empty Dispatcher.
func NewDispatcher() *Dispatcher {
	return &Dispatcher{
		handlers:  make(map[string]HandlerFunc),
		notifiers: make(map[string]NotifyHandler),
	}
}

// Use appends middleware to the chain. Middleware is applied in registration
// order, outermost first.
func (d *Dispatcher) Use(mw ...MiddlewareFunc) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.middlewares = append(d.middlewares, mw...)
}

// Register maps a method name to a typed Go function via reflection.
//
// The function signature must be one of:
//
//	func(ctx context.Context, p1 T1, p2 T2, ...) (ResultType, error)
//	func(ctx context.Context, p1 T1, p2 T2, ...) error
//	func(p1 T1, p2 T2, ...) (ResultType, error)
//	func(p1 T1, p2 T2, ...) error
func (d *Dispatcher) Register(method string, fn interface{}) error {
	handler, err := reflectHandler(fn)
	if err != nil {
		return fmt.Errorf("dispatcher.Register(%q): %w", method, err)
	}
	d.mu.Lock()
	d.handlers[method] = handler
	d.mu.Unlock()
	return nil
}

// RegisterRaw maps a method name to a raw HandlerFunc directly,
// useful when you want full control over param parsing.
func (d *Dispatcher) RegisterRaw(method string, fn HandlerFunc) {
	d.mu.Lock()
	d.handlers[method] = fn
	d.mu.Unlock()
}

// RegisterNotify maps a notification method to a NotifyHandler.
func (d *Dispatcher) RegisterNotify(method string, fn NotifyHandler) {
	d.mu.Lock()
	d.notifiers[method] = fn
	d.mu.Unlock()
}

// Dispatch executes the handler for method with the given params.
func (d *Dispatcher) Dispatch(ctx context.Context, method string, params []interface{}) (interface{}, error) {
	d.mu.RLock()
	h, ok := d.handlers[method]
	mws := d.middlewares
	d.mu.RUnlock()

	if !ok {
		return nil, &RPCError{Code: -32601, Message: fmt.Sprintf("method not found: %s", method)}
	}

	// Apply middleware chain (outermost first).
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}

	return h(ctx, params)
}

// DispatchNotify executes the notify handler for method (best-effort, no error).
func (d *Dispatcher) DispatchNotify(ctx context.Context, method string, params []interface{}) {
	d.mu.RLock()
	h, ok := d.notifiers[method]
	d.mu.RUnlock()
	if ok {
		go h(ctx, params)
	}
}

// Methods returns all currently registered request method names.
func (d *Dispatcher) Methods() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.handlers))
	for k := range d.handlers {
		out = append(out, k)
	}
	return out
}

// ── reflection adapter ────────────────────────────────────────────────────────

var (
	ctxType   = reflect.TypeOf((*context.Context)(nil)).Elem()
	errType   = reflect.TypeOf((*error)(nil)).Elem()
)

// reflectHandler wraps a typed Go function into a HandlerFunc using reflection.
func reflectHandler(fn interface{}) (HandlerFunc, error) {
	if fn == nil {
		return nil, ErrHandlerNotFunc
	}
	fv := reflect.ValueOf(fn)
	ft := fv.Type()
	if ft.Kind() != reflect.Func {
		return nil, ErrHandlerNotFunc
	}

	// Validate return types: must end with error, optionally preceded by one value.
	numOut := ft.NumOut()
	if numOut == 0 || numOut > 2 {
		return nil, fmt.Errorf("%w: got %d return values", ErrInvalidReturn, numOut)
	}
	if !ft.Out(numOut - 1).Implements(errType) {
		return nil, fmt.Errorf("%w: last return must be error", ErrInvalidReturn)
	}

	// Determine if first param is context.Context.
	hasCtx := ft.NumIn() > 0 && ft.In(0).Implements(ctxType)
	paramStart := 0
	if hasCtx {
		paramStart = 1
	}
	numParams := ft.NumIn() - paramStart

	return func(ctx context.Context, params []interface{}) (interface{}, error) {
		// Build input args.
		in := make([]reflect.Value, ft.NumIn())
		idx := 0
		if hasCtx {
			in[0] = reflect.ValueOf(ctx)
			idx = 1
		}

		for i := 0; i < numParams; i++ {
			pType := ft.In(idx + i)
			var val interface{}
			if i < len(params) {
				val = params[i]
			}
			converted, err := convertTo(val, pType)
			if err != nil {
				return nil, &RPCError{
					Code:    -32602,
					Message: fmt.Sprintf("invalid param[%d]: %v", i, err),
				}
			}
			in[idx+i] = converted
		}

		out := fv.Call(in)

		// Extract error (always last).
		var retErr error
		if errVal := out[len(out)-1]; !errVal.IsNil() {
			retErr = errVal.Interface().(error)
		}

		// Extract result (if present).
		var result interface{}
		if len(out) == 2 {
			result = out[0].Interface()
		}

		return result, retErr
	}, nil
}

// convertTo converts a msgpack-decoded value (interface{}) to the target reflect.Type.
func convertTo(val interface{}, target reflect.Type) (reflect.Value, error) {
	if val == nil {
		// Return zero value for non-pointer types, nil for pointer/interface types.
		return reflect.Zero(target), nil
	}

	src := reflect.ValueOf(val)

	// Direct assignability.
	if src.Type().AssignableTo(target) {
		return src, nil
	}

	// Convertibility (e.g. int64 -> int, uint64 -> int32, etc.).
	if src.Type().ConvertibleTo(target) {
		return src.Convert(target), nil
	}

	// Try msgpack round-trip for complex types (structs, maps, slices).
	dest := reflect.New(target)
	encoded, err := marshalInterface(val)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("cannot marshal %T to %s: %w", val, target, err)
	}
	if err := unmarshalInterface(encoded, dest.Interface()); err != nil {
		return reflect.Value{}, fmt.Errorf("cannot convert %T to %s: %w", val, target, err)
	}
	return dest.Elem(), nil
}

func marshalInterface(v interface{}) ([]byte, error) {
	return marshal(v)
}

func unmarshalInterface(data []byte, v interface{}) error {
	return unmarshal(data, v)
}
