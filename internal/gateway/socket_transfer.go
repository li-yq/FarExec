package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"farexec/internal/instance"
	"farexec/internal/rpc"
	"farexec/internal/transfer"
	"farexec/internal/transport"
)

const tarMediaType = "application/x-tar"

type pullRequest struct {
	Instance string   `json:"instance"`
	Base     string   `json:"base"`
	Files    []string `json:"files"`
}

func (e *executor) pull(w http.ResponseWriter, r *http.Request) {
	if !transferRequest(w, r, http.MethodPost, e.store) {
		return
	}
	var request pullRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, rpc.MaxMessageSize))
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		http.Error(w, "pull request exceeds 4 MiB", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil || json.Unmarshal(body, &request) != nil {
		http.Error(w, "invalid pull parameters", http.StatusBadRequest)
		return
	}
	cmd, release, err := e.store.PullCommand(request.Instance, request.Base, request.Files)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	defer release()
	w.Header().Set("Content-Type", tarMediaType)
	w.Header().Set("Trailer", transport.TransferStatus)
	w.WriteHeader(http.StatusOK)
	status := "succeeded"
	if err := transfer.PullCommand(r.Context(), cmd, w); err != nil {
		status = "failed"
	}
	w.Header().Set(transport.TransferStatus, status)
}

func (e *executor) push(w http.ResponseWriter, r *http.Request) {
	if !transferRequest(w, r, http.MethodPut, e.store) {
		return
	}
	// Extraction can reject input before reading the full request. In that case
	// do not let net/http drain an unbounded upload to reuse the connection.
	reject := func(message string, status int) {
		w.Header().Set("Connection", "close")
		http.Error(w, message, status)
	}
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(params["instance"]) != 1 || len(params["base"]) != 1 ||
		len(params["overwrite"]) > 1 || len(params) != 2+len(params["overwrite"]) {
		reject("invalid push parameters", http.StatusBadRequest)
		return
	}
	overwrite := false
	if params.Has("overwrite") {
		switch params.Get("overwrite") {
		case "true":
			overwrite = true
		case "false":
		default:
			reject("invalid overwrite parameter", http.StatusBadRequest)
			return
		}
	}
	cmd, release, err := e.store.PushCommand(params.Get("instance"), params.Get("base"), overwrite)
	if err != nil {
		reject(err.Error(), http.StatusBadRequest)
		return
	}
	defer release()
	interrupt := func() {
		// If tar fails while the client is idle, unblock the request body read.
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
	if err := transfer.PushCommand(r.Context(), cmd, r.Body, interrupt, true); err != nil {
		reject("archive extraction failed", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func transferRequest(w http.ResponseWriter, r *http.Request, method string, store *instance.Store) bool {
	if r.Method != method {
		w.Header().Set("Allow", method)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	if store == nil {
		http.Error(w, "file transfers are unavailable", http.StatusNotFound)
		return false
	}
	return true
}

func socketPull(socket *transport.Socket, params pullRequest) (transfer.Source, error) {
	body, err := json.Marshal(params)
	if err != nil || len(body) > rpc.MaxMessageSize {
		return nil, errors.New("pull parameters exceed the socket request limit")
	}
	return func(ctx context.Context, out io.Writer) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, socket.Address.Origin+"/pull", bytes.NewReader(body))
		if err != nil {
			return errors.New("cannot create pull request")
		}
		req.Header.Set("Content-Type", "application/json")
		req.GetBody = nil
		resp, err := socket.Do(req)
		if err != nil {
			return errors.New("socket pull request failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return transferHTTPError("pull", resp.StatusCode)
		}
		if _, err := io.Copy(out, resp.Body); err != nil {
			return errors.New("socket pull stream failed")
		}
		values := resp.Trailer.Values(transport.TransferStatus)
		if len(values) != 1 || values[0] != "succeeded" {
			return errors.New("socket pull did not confirm success")
		}
		return nil
	}, nil
}

func socketPush(socket *transport.Socket, instance, base string, overwrite bool) transfer.Target {
	params := url.Values{"instance": {instance}, "base": {base}, "overwrite": {strconv.FormatBool(overwrite)}}
	return func(ctx context.Context, in io.ReadCloser) error {
		body := &uploadBody{reader: in}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, socket.Address.Origin+"/push?"+params.Encode(), body)
		if err != nil {
			return errors.New("cannot create push request")
		}
		req.Header.Set("Content-Type", tarMediaType)
		resp, err := socket.Do(req)
		if err != nil {
			return errors.New("socket push request failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return transferHTTPError("push", resp.StatusCode)
		}
		if !body.complete.Load() {
			return errors.New("socket push completed before the archive ended")
		}
		return nil
	}
}

type uploadBody struct {
	reader   io.ReadCloser
	complete atomic.Bool
}

func (b *uploadBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	if err == io.EOF {
		b.complete.Store(true)
	}
	return n, err
}

func (b *uploadBody) Close() error { return b.reader.Close() }

func transferHTTPError(stage string, status int) error {
	if status == http.StatusUnauthorized {
		return errors.New("socket authentication failed")
	}
	return errors.New("socket " + stage + " returned HTTP " + strconv.Itoa(status))
}
