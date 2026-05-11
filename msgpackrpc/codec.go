package msgpackrpc

import (
	"fmt"
	"io"

	"github.com/vmihailenco/msgpack/v5"
)

// codec handles low-level msgpack framing for the msgpack-rpc wire protocol.
// Each message is a msgpack array:
//
//	Request:       [0, msgid, "method", [args...]]
//	Response:      [1, msgid, error|nil, result|nil]
//	Notification:  [2, "method", [args...]]
type codec struct {
	enc *msgpack.Encoder
	dec *msgpack.Decoder
}

func newCodec(r io.Reader, w io.Writer) *codec {
	enc := msgpack.NewEncoder(w)
	enc.SetCustomStructTag("msgpack")
	dec := msgpack.NewDecoder(r)
	dec.SetCustomStructTag("msgpack")
	dec.UseLooseInterfaceDecoding(true)
	return &codec{enc: enc, dec: dec}
}

// writeRequest encodes and sends a request message.
func (c *codec) writeRequest(req *Request) error {
	return c.enc.Encode([]interface{}{
		TypeRequest,
		req.MsgID,
		req.Method,
		req.Params,
	})
}

// writeResponse encodes and sends a response message.
func (c *codec) writeResponse(resp *Response) error {
	return c.enc.Encode([]interface{}{
		TypeResponse,
		resp.MsgID,
		resp.Error,
		resp.Result,
	})
}

// writeNotification encodes and sends a notification message.
func (c *codec) writeNotification(n *Notification) error {
	return c.enc.Encode([]interface{}{
		TypeNotification,
		n.Method,
		n.Params,
	})
}

// readMessage reads the next message from the wire and returns one of:
// *Request, *Response, or *Notification.
func (c *codec) readMessage() (interface{}, error) {
	var raw []interface{}
	if err := c.dec.Decode(&raw); err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, ErrInvalidMessage
	}

	msgType, ok := toUint8(raw[0])
	if !ok {
		return nil, fmt.Errorf("%w: unknown type %T", ErrInvalidMessage, raw[0])
	}

	switch msgType {
	case TypeRequest:
		return parseRequest(raw)
	case TypeResponse:
		return parseResponse(raw)
	case TypeNotification:
		return parseNotification(raw)
	default:
		return nil, fmt.Errorf("%w: type=%d", ErrInvalidMessage, msgType)
	}
}

func parseRequest(raw []interface{}) (*Request, error) {
	if len(raw) != 4 {
		return nil, fmt.Errorf("%w: request needs 4 fields, got %d", ErrInvalidMessage, len(raw))
	}
	id, ok := toUint32(raw[1])
	if !ok {
		return nil, fmt.Errorf("%w: invalid msgid type %T", ErrInvalidMessage, raw[1])
	}
	method, ok := raw[2].(string)
	if !ok {
		return nil, fmt.Errorf("%w: method must be string, got %T", ErrInvalidMessage, raw[2])
	}
	params, _ := toSlice(raw[3])
	return &Request{MsgID: id, Method: method, Params: params}, nil
}

func parseResponse(raw []interface{}) (*Response, error) {
	if len(raw) != 4 {
		return nil, fmt.Errorf("%w: response needs 4 fields, got %d", ErrInvalidMessage, len(raw))
	}
	id, ok := toUint32(raw[1])
	if !ok {
		return nil, fmt.Errorf("%w: invalid msgid type %T", ErrInvalidMessage, raw[1])
	}
	return &Response{MsgID: id, Error: raw[2], Result: raw[3]}, nil
}

func parseNotification(raw []interface{}) (*Notification, error) {
	if len(raw) != 3 {
		return nil, fmt.Errorf("%w: notification needs 3 fields, got %d", ErrInvalidMessage, len(raw))
	}
	method, ok := raw[1].(string)
	if !ok {
		return nil, fmt.Errorf("%w: method must be string, got %T", ErrInvalidMessage, raw[1])
	}
	params, _ := toSlice(raw[2])
	return &Notification{Method: method, Params: params}, nil
}

// ── helpers ──────────────────────────────────────────────────────────────────

func toUint8(v interface{}) (uint8, bool) {
	switch n := v.(type) {
	case uint8:
		return n, true
	case int8:
		return uint8(n), true
	case uint64:
		return uint8(n), true
	case int64:
		return uint8(n), true
	case int:
		return uint8(n), true
	}
	return 0, false
}

func toUint32(v interface{}) (uint32, bool) {
	switch n := v.(type) {
	case uint32:
		return n, true
	case uint64:
		return uint32(n), true
	case int64:
		return uint32(n), true
	case int:
		return uint32(n), true
	case uint8:
		return uint32(n), true
	}
	return 0, false
}

func toSlice(v interface{}) ([]interface{}, bool) {
	if v == nil {
		return nil, true
	}
	s, ok := v.([]interface{})
	return s, ok
}
