// Package msgpackrpc implements the MessagePack-RPC protocol specification:
// https://github.com/msgpack-rpc/msgpack-rpc/blob/master/spec.md
//
// Message format:
//   Request:      [type=0, msgid, method, params]
//   Response:     [type=1, msgid, error, result]
//   Notification: [type=2, method, params]
package msgpackrpc

import (
	"errors"
	"fmt"
)

// Message type constants as per the msgpack-rpc spec.
const (
	TypeRequest      uint8 = 0
	TypeResponse     uint8 = 1
	TypeNotification uint8 = 2
)

// Request represents an incoming RPC request (type=0).
type Request struct {
	MsgID  uint32
	Method string
	Params []interface{}
}

// Response represents an outgoing or incoming RPC response (type=1).
type Response struct {
	MsgID  uint32
	Error  interface{}
	Result interface{}
}

// Notification represents a fire-and-forget message (type=2).
type Notification struct {
	Method string
	Params []interface{}
}

// RPCError is a structured error returned over the wire.
type RPCError struct {
	Code    int    `msgpack:"code"`
	Message string `msgpack:"message"`
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// NewRPCError creates a structured RPC error.
func NewRPCError(code int, msg string) *RPCError {
	return &RPCError{Code: code, Message: msg}
}

// Sentinel errors.
var (
	ErrClosed          = errors.New("gomsgpack-rpc: session closed")
	ErrMethodNotFound  = errors.New("gomsgpack-rpc: method not found")
	ErrInvalidMessage  = errors.New("gomsgpack-rpc: invalid message format")
	ErrTimeout         = errors.New("gomsgpack-rpc: request timed out")
	ErrHandlerNotFunc  = errors.New("gomsgpack-rpc: handler must be a function")
	ErrInvalidReturn   = errors.New("gomsgpack-rpc: handler must return (T, error) or (error)")
)
