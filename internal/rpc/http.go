package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
)

type HTTPClient struct {
	URL string
	Do  func(*http.Request) (*http.Response, error)
}

func (c HTTPClient) Call(ctx context.Context, method string, params, result any) error {
	if err := ctx.Err(); err != nil {
		return &CallError{Stage: "sending request", Err: err}
	}
	encoded, err := encodeRequest(1, method, params)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(encoded[:len(encoded)-1]))
	if err != nil {
		return &CallError{Stage: "sending request", Err: errInvalidResponse}
	}
	req.Header.Set("Content-Type", "application/json")
	// A POST without GetBody or an idempotency key is never replayed after writing.
	req.GetBody = nil
	resp, err := c.Do(req)
	failure := func(cause error) error {
		if ctx.Err() != nil {
			cause = ctx.Err()
		}
		return &CallError{Stage: "waiting for response", MayHaveRun: true, Err: cause}
	}
	if err != nil {
		return failure(errRead)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return PublicError("socket authentication failed")
	case http.StatusRequestEntityTooLarge:
		return ErrRequestTooLarge
	default:
		return failure(errInvalidResponse)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxMessageSize+2))
	if err != nil {
		return failure(errRead)
	}
	body = bytes.TrimSuffix(body, []byte("\n"))
	if len(body) > MaxMessageSize {
		return ErrResponseTooLarge
	}
	id, reply, err := decodeReply(body)
	if err != nil || id != 1 {
		return failure(errInvalidResponse)
	}
	return decodeResult(reply, result)
}

func HTTPHandler(handler Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxMessageSize))
		if err != nil {
			var limit *http.MaxBytesError
			if errors.As(err, &limit) {
				http.Error(w, "request exceeds 4 MiB", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "cannot read request", http.StatusBadRequest)
			}
			return
		}
		line, err := ServeMessage(r.Context(), body, handler)
		if err != nil {
			http.Error(w, "cannot encode response", http.StatusInternalServerError)
			return
		}
		if line == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(line)
	}
}
