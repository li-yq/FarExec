package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

type responseError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  *any            `json:"result,omitempty"`
	Error   *responseError  `json:"error,omitempty"`
}

// Serve reads requests and invokes handler concurrently. On clean input EOF it
// drains accepted requests. The caller owns the streams, including unblocking
// any I/O still in progress after cancellation or a transport error.
func Serve(ctx context.Context, r io.Reader, w io.Writer, handler func(context.Context, string, json.RawMessage) (any, error)) error {
	return ServeWithInputDone(ctx, r, w, handler, nil)
}

// ServeWithInputDone calls inputDone on clean input EOF before draining accepted
// requests. It lets the service stop connection-owned work that handlers may
// be waiting on.
func ServeWithInputDone(ctx context.Context, r io.Reader, w io.Writer, handler func(context.Context, string, json.RawMessage) (any, error), inputDone func()) error {
	serveCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	go func() {
		var calls sync.WaitGroup
		var writeMu sync.Mutex
		s := scanLines(r)
		for serveCtx.Err() == nil && s.Scan() {
			if len(s.Bytes()) > maxLine {
				stop(errLineTooLong)
				return
			}
			req, problem := decodeRequest(s.Bytes())
			calls.Go(func() {
				if serveCtx.Err() != nil {
					return
				}
				line, err := respond(serveCtx, req, problem, handler)
				if line == nil && err == nil {
					return
				}
				if err != nil {
					stop(err)
					return
				}
				writeMu.Lock()
				defer writeMu.Unlock()
				if serveCtx.Err() == nil {
					if err := writeLine(w, line); err != nil {
						stop(err)
					}
				}
			})
		}
		if err := scanError(s); err != nil {
			stop(err)
			return
		}
		if serveCtx.Err() == nil && inputDone != nil {
			inputDone()
		}
		calls.Wait()
		stop(io.EOF)
	}()
	<-serveCtx.Done()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := context.Cause(serveCtx); err != io.EOF {
		return err
	}
	return nil
}

func decodeRequest(line []byte) (request, *responseError) {
	var req request
	err := json.Unmarshal(line, &req)
	if _, syntax := err.(*json.SyntaxError); syntax || !utf8.Valid(line) {
		return request{}, &responseError{codeParseError, "Parse error"}
	}
	if err != nil || req.Version != version || req.Method == nil ||
		(req.ID != nil && !validID(req.ID)) {
		return request{}, &responseError{codeInvalidRequest, "Invalid Request"}
	}
	if req.Params != nil && !structured(req.Params) {
		return req, &responseError{codeInvalidParams, "Invalid params"}
	}
	return req, nil
}

type Handler func(context.Context, string, json.RawMessage) (any, error)

// ServeMessage handles exactly one JSON-RPC message.
func ServeMessage(ctx context.Context, body []byte, handler Handler) ([]byte, error) {
	if len(body) > MaxMessageSize {
		return nil, ErrRequestTooLarge
	}
	req, problem := decodeRequest(body)
	return respond(ctx, req, problem, handler)
}

func respond(ctx context.Context, req request, problem *responseError, handler Handler) ([]byte, error) {
	resp := response{Version: version, ID: req.ID, Error: problem}
	if problem == nil {
		result, err := handler(ctx, *req.Method, req.Params)
		if req.ID == nil { // Notification.
			return nil, nil
		}
		var public PublicError
		switch {
		case err == nil:
			resp.Result = &result
		case errors.Is(err, ErrMethodNotFound):
			resp.Error = &responseError{codeMethodNotFound, "Method not found"}
		case errors.As(err, &public):
			resp.Error = &responseError{codePublicError, public.Error()}
		default:
			resp.Error = &responseError{codeInternalError, "Internal error"}
		}
	}
	line, err := encodeLine(resp)
	if err != nil && (resp.Result != nil || resp.Error != nil && resp.Error.Code == codePublicError) {
		if err == errLineTooLong && resp.Result != nil {
			resp.Error = &responseError{codeResponseTooBig, "Response exceeds 4 MiB"}
		} else {
			resp.Error = &responseError{codeInternalError, "Internal error"}
		}
		resp.Result = nil
		line, err = encodeLine(resp)
	}
	return line, err
}
