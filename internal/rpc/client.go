package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

// ErrRequestTooLarge identifies an encoded request rejected before any bytes were sent.
var ErrRequestTooLarge = fmt.Errorf("rpc: request too large: %w", errLineTooLong)

var ErrResponseTooLarge = fmt.Errorf("rpc: response too large: %w", errLineTooLong)

var errInvalidResponse = errors.New("rpc: invalid JSON-RPC response on stdout")

type callReply struct {
	result json.RawMessage
	err    error
}

type outgoingCall struct {
	ctx   context.Context
	line  []byte
	state atomic.Uint32
}

const (
	awaitingWriter uint32 = iota
	writing
	abandoned
	sent
)

// CallError locates a failure in the RPC exchange. Once writing starts a
// caller must allow for the possibility that the Executor received the call.
type CallError struct {
	Stage      string
	MayHaveRun bool
	Err        error
}

func (e *CallError) Error() string { return e.Err.Error() }
func (e *CallError) Unwrap() error { return e.Err }

// Disconnected reports transport failure. Protocol and remote application
// errors are kept separate so callers can avoid retrying them.
func (e *CallError) Disconnected() bool {
	return errors.Is(e.Err, io.EOF) || errors.Is(e.Err, errRead) || errors.Is(e.Err, errWrite)
}

func (c *outgoingCall) failure(err error) error {
	c.state.CompareAndSwap(awaitingWriter, abandoned)
	stage := "sending request"
	state := c.state.Load()
	if state == sent {
		stage = "waiting for response"
	}
	return &CallError{Stage: stage, MayHaveRun: state == writing || state == sent, Err: err}
}

// Client sends concurrent calls over a single pair of streams.
type Client struct {
	done   chan struct{}
	writes chan *outgoingCall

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
		writes:  make(chan *outgoingCall),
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

	replies := make(chan callReply, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return &CallError{Stage: "sending request", Err: c.err}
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

	line, err := encodeRequest(id, method, params)
	if err != nil {
		return err
	}

	call := &outgoingCall{ctx: ctx, line: line}
	select {
	case <-ctx.Done():
		return call.failure(ctx.Err())
	case <-c.done:
		return call.failure(c.err)
	case c.writes <- call:
	}

	var reply callReply
	select {
	case <-ctx.Done():
		select {
		case reply = <-replies:
		default:
			return call.failure(ctx.Err())
		}
	case reply = <-replies:
	case <-c.done:
		// EOF may follow immediately after the reader delivered the reply.
		select {
		case reply = <-replies:
		default:
			return call.failure(c.err)
		}
	}

	return decodeResult(reply, result)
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
			if call.ctx.Err() != nil || !call.state.CompareAndSwap(awaitingWriter, writing) {
				continue
			}
			if err := writeLine(w, call.line); err != nil {
				c.stop(err)
				return
			}
			call.state.Store(sent)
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
			reply.err = ErrResponseTooLarge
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

func encodeRequest(id uint64, method string, params any) ([]byte, error) {
	encoded, err := json.Marshal(params)
	if err != nil {
		return nil, errEncode
	}
	if string(encoded) == "null" {
		encoded = nil
	} else if !structured(encoded) {
		return nil, errors.New("rpc: params must be an object or array")
	}

	line, err := encodeLine(request{Version: version, ID: strconv.AppendUint(nil, id, 10), Method: &method, Params: encoded})
	if err == errLineTooLong {
		return nil, ErrRequestTooLarge
	}
	return line, err
}

func decodeResult(reply callReply, result any) error {
	if reply.err != nil {
		return reply.err
	}
	if result != nil && json.Unmarshal(reply.result, result) != nil {
		return &CallError{Stage: "decoding response", MayHaveRun: true, Err: errors.New("rpc: cannot decode result")}
	}
	return nil
}
