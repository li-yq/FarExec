package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"unicode/utf8"
)

// ErrRequestTooLarge identifies an encoded request rejected before any bytes were sent.
var ErrRequestTooLarge = fmt.Errorf("rpc: request too large: %w", errLineTooLong)

var errInvalidResponse = errors.New("rpc: invalid JSON-RPC response on stdout")

type callReply struct {
	result json.RawMessage
	err    error
}

type outgoingCall struct {
	ctx  context.Context
	line []byte
}

// Client sends concurrent calls over a single pair of streams.
type Client struct {
	done   chan struct{}
	writes chan outgoingCall

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan callReply
	err     error
}

// NewClient starts reading responses and serializes writes to w. The caller owns
// the streams and can close them to unblock I/O when the connection is finished.
func NewClient(r io.Reader, w io.Writer) *Client {
	c := &Client{
		done:    make(chan struct{}),
		writes:  make(chan outgoingCall),
		pending: make(map[uint64]chan callReply),
	}
	go c.read(r)
	go c.write(w)
	return c
}

// Done closes when the connection reaches EOF or encounters a fatal error.
func (c *Client) Done() <-chan struct{} { return c.done }

// Call sends a request once and decodes its reply into result, if non-nil.
// Cancellation stops the local wait. The server may still execute a sent call.
func (c *Client) Call(ctx context.Context, method string, params any, result any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	encoded, err := json.Marshal(params)
	if err != nil {
		return errEncode
	}
	if string(encoded) == "null" {
		encoded = nil
	} else if !structured(encoded) {
		return errors.New("rpc: params must be an object or array")
	}

	replies := make(chan callReply, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return c.err
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = replies
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	line, err := encodeLine(request{
		Version: version,
		ID:      strconv.AppendUint(nil, id, 10),
		Method:  &method,
		Params:  encoded,
	})
	if err == errLineTooLong {
		return ErrRequestTooLarge
	}
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err
	case c.writes <- outgoingCall{ctx, line}:
	}

	var reply callReply
	select {
	case <-ctx.Done():
		return ctx.Err()
	case reply = <-replies:
	case <-c.done:
		// EOF may follow immediately after the reader delivered the reply.
		select {
		case reply = <-replies:
		default:
			return c.err
		}
	}
	if reply.err != nil {
		return reply.err
	}
	if result != nil && json.Unmarshal(reply.result, result) != nil {
		return errors.New("rpc: cannot decode result")
	}
	return nil
}

func (c *Client) stop(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
		clear(c.pending)
		close(c.done)
	}
}

func (c *Client) write(w io.Writer) {
	for {
		select {
		case <-c.done:
			return
		case call := <-c.writes:
			select {
			case <-c.done:
				return
			default:
			}
			if call.ctx.Err() != nil {
				continue
			}
			if err := writeLine(w, call.line); err != nil {
				c.stop(err)
				return
			}
		}
	}
}

func (c *Client) read(r io.Reader) {
	s := scanLines(r)
	for s.Scan() {
		if len(s.Bytes()) > maxLine {
			c.stop(errLineTooLong)
			return
		}
		id, reply, err := decodeReply(s.Bytes())
		if err != nil {
			c.stop(err)
			return
		}
		c.mu.Lock()
		if ch := c.pending[id]; ch != nil {
			delete(c.pending, id)
			ch <- reply
		}
		closed := c.err != nil
		c.mu.Unlock()
		if closed {
			return
		}
	}
	err := scanError(s)
	if err == nil {
		err = io.EOF
	}
	c.stop(err)
}

func decodeReply(line []byte) (uint64, callReply, error) {
	var msg struct {
		Version string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  json.RawMessage `json:"result"`
		Error   json.RawMessage `json:"error"`
	}
	if !utf8.Valid(line) || json.Unmarshal(line, &msg) != nil || msg.Version != version ||
		len(msg.ID) == 0 || !validID(msg.ID) || (msg.Result == nil) == (msg.Error == nil) {
		return 0, callReply{}, errInvalidResponse
	}
	reply := callReply{result: msg.Result}
	if msg.Error != nil {
		var remote struct {
			Code    *int    `json:"code"`
			Message *string `json:"message"`
		}
		if json.Unmarshal(msg.Error, &remote) != nil || remote.Code == nil || remote.Message == nil {
			return 0, callReply{}, errInvalidResponse
		}
		switch *remote.Code {
		case codeMethodNotFound:
			reply.err = ErrMethodNotFound
		case codePublicError:
			reply.err = PublicError(*remote.Message)
		case codeResponseTooBig:
			reply.err = errLineTooLong
		default:
			reply.err = fmt.Errorf("rpc: remote error (%d)", *remote.Code)
		}
	}
	if string(msg.ID) == "null" {
		if reply.err != nil {
			return 0, callReply{}, reply.err
		}
		return 0, callReply{}, errInvalidResponse
	}
	// The client only issues positive integer IDs. Other IDs cannot match.
	id, err := strconv.ParseUint(string(msg.ID), 10, 64)
	if err != nil {
		return 0, reply, nil
	}
	return id, reply, nil
}
