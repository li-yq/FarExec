package rpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testPipe(t *testing.T) (*io.PipeReader, *io.PipeWriter) {
	t.Helper()
	r, w := io.Pipe()
	t.Cleanup(func() {
		r.Close()
		w.Close()
	})
	return r, w
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for channel")
		var zero T
		return zero
	}
}

func TestConcurrentCallsOutOfOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requests, send := testPipe(t)
	responses, reply := testPipe(t)
	started, release := make(chan struct{}), make(chan struct{})
	served := make(chan error, 1)
	go func() {
		served <- Serve(ctx, requests, reply, func(ctx context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "missing":
				return nil, ErrMethodNotFound
			case "slow":
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return "slow result", nil
			}
			return params, nil
		})
		reply.Close()
	}()
	c := NewClient(responses, send)
	slow := make(chan error, 1)
	go func() {
		var result string
		err := c.Call(ctx, "slow", nil, &result)
		if err == nil && result != "slow result" {
			err = fmt.Errorf("unexpected slow result %q", result)
		}
		slow <- err
	}()
	receive(t, started)
	const count = 24
	fast := make(chan error, count)
	for i := range count {
		go func() {
			var result []int
			err := c.Call(ctx, "fast", []int{i}, &result)
			if err == nil && (len(result) != 1 || result[0] != i) {
				err = fmt.Errorf("call %d got %v", i, result)
			}
			fast <- err
		}()
	}
	for range count {
		if err := receive(t, fast); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	if err := receive(t, slow); err != nil {
		t.Fatal(err)
	}
	if err := c.Call(ctx, "missing", nil, nil); !errors.Is(err, ErrMethodNotFound) {
		t.Fatalf("unknown method: %v", err)
	}
	send.Close()
	if err := receive(t, served); err != nil {
		t.Fatal(err)
	}
	receive(t, c.Done())
	if err := c.Call(ctx, "closed", nil, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("call after EOF: %v", err)
	}
}

func TestTimeoutIgnoresLateReply(t *testing.T) {
	requests, send := testPipe(t)
	responses, reply := testPipe(t)
	peer := make(chan error, 1)
	go func() {
		defer reply.Close()
		dec := json.NewDecoder(requests)
		var first, second request
		if err := dec.Decode(&first); err != nil {
			peer <- err
			return
		}
		if err := dec.Decode(&second); err != nil {
			peer <- err
			return
		}
		if bytes.Equal(first.ID, second.ID) {
			peer <- errors.New("request ID was reused")
			return
		}
		_, err := fmt.Fprintf(reply, "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":\"late\"}\n"+
			"{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":\"current\"}", first.ID, second.ID)
		peer <- err
	}()
	c := NewClient(responses, send)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	var abandoned, current string
	if err := c.Call(ctx, "first", nil, &abandoned); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first call: %v", err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.Call(ctx, "second", nil, &current); err != nil || current != "current" || abandoned != "" {
		t.Fatalf("second call: current=%q abandoned=%q err=%v", current, abandoned, err)
	}
	if err := receive(t, peer); err != nil {
		t.Fatal(err)
	}
	receive(t, c.Done())
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestCancelDuringBlockedWrite(t *testing.T) {
	requests, send := testPipe(t)
	responses, reply := testPipe(t)
	started := make(chan struct{}, 2)
	c := NewClient(responses, writerFunc(func(p []byte) (int, error) {
		started <- struct{}{}
		return send.Write(p)
	}))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- c.Call(ctx, "blocked", nil, nil) }()
	receive(t, started)
	cancel()
	if err := receive(t, first); !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked call: %v", err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := c.Call(ctx, "queued", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued call: %v", err)
	}
	seen := make(chan error, 1)
	go func() {
		dec := json.NewDecoder(requests)
		for _, method := range []string{"blocked", "next"} {
			var req request
			if err := dec.Decode(&req); err != nil {
				seen <- err
				return
			}
			if req.Method == nil || *req.Method != method {
				seen <- fmt.Errorf("received unexpected request: %+v", req)
				return
			}
			if _, err := fmt.Fprintf(reply, "{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":null}\n", req.ID); err != nil {
				seen <- err
				return
			}
		}
		seen <- nil
	}()
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.Call(ctx, "next", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, seen); err != nil {
		t.Fatal(err)
	}
}

func TestClientRejectsPollutionAndOversize(t *testing.T) {
	for _, tt := range []struct {
		name, line string
		want       error
	}{
		{"stdout pollution", "login banner with private contents\n", errInvalidResponse},
		{"non-response JSON", "{\"jsonrpc\":\"2.0\",\"method\":\"describe\"}\n", errInvalidResponse},
		{"conflicting result and error", "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null,\"error\":null}\n", errInvalidResponse},
		{"invalid UTF-8", "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"\xff\"}\n", errInvalidResponse},
		{"oversize", strings.Repeat(" ", maxLine+1) + "\n", errLineTooLong},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClient(strings.NewReader(tt.line), io.Discard)
			receive(t, c.Done())
			if err := c.Call(t.Context(), "describe", nil, nil); !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestLineLimit(t *testing.T) {
	value := strings.Repeat("x", maxLine-2)
	line, err := encodeLine(value)
	if err != nil || len(line) != maxLine+1 {
		t.Fatalf("encoding at limit: length=%d err=%v", len(line), err)
	}
	for _, suffix := range []string{"", "\n", "\r\n"} {
		s := scanLines(io.MultiReader(bytes.NewReader(line[:maxLine]), strings.NewReader(suffix)))
		if !s.Scan() || len(s.Bytes()) != maxLine || s.Scan() || scanError(s) != nil {
			t.Fatalf("line at limit with ending %q: %v", suffix, scanError(s))
		}
	}
	if _, err := encodeLine(strings.Repeat("\n", maxLine/2)); err != errLineTooLong {
		t.Fatalf("escaped newline encoding exceeded limit: %v", err)
	}
	if err := Serve(t.Context(), strings.NewReader(value+"xxxx\n"), io.Discard, nil); err != errLineTooLong {
		t.Fatalf("oversized input to Serve: %v", err)
	}
}

func TestOversizeMessagesLeaveConnectionUsable(t *testing.T) {
	requests, send := testPipe(t)
	responses, reply := testPipe(t)
	var calls atomic.Int32
	go func() {
		defer reply.Close()
		Serve(t.Context(), requests, reply, func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			calls.Add(1)
			if method == "big" {
				return strings.Repeat("x", maxLine), nil
			}
			return "ok", nil
		})
	}()
	c := NewClient(responses, send)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.Call(ctx, "describe", []string{strings.Repeat("x", maxLine)}, nil); !errors.Is(err, ErrRequestTooLarge) || !errors.Is(err, errLineTooLong) {
		t.Fatalf("oversized request: %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("oversized request reached the handler: %d calls", n)
	}
	if err := c.Call(ctx, "big", nil, nil); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("oversized response: %v", err)
	}
	var result string
	if err := c.Call(ctx, "describe", nil, &result); err != nil || result != "ok" || calls.Load() != 2 {
		t.Fatalf("describe: result=%q calls=%d err=%v", result, calls.Load(), err)
	}
}

func TestServeWireErrorsAndCleanEOF(t *testing.T) {
	input := strings.NewReader("bad json\n" +
		`{"jsonrpc":"1.0","id":4,"method":"bad version"}` + "\n" +
		`{"jsonrpc":"2.0","id":"params","method":"bad params","params":1}` + "\n" +
		`{"jsonrpc":"2.0","id":7,"method":"missing"}` + "\n" +
		`{"jsonrpc":"2.0","id":"domain","method":"domain"}` + "\n" +
		`{"jsonrpc":"2.0","id":9007199254740993,"method":"private"}` + "\n" +
		`{"jsonrpc":"2.0","id":"success","method":"describe"}`)
	var out bytes.Buffer
	err := Serve(t.Context(), input, &out, func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case "missing":
			return nil, fmt.Errorf("private method detail: %w", ErrMethodNotFound)
		case "domain":
			return nil, fmt.Errorf("private domain detail: %w", PublicError("instance already exists"))
		case "private":
			return nil, errors.New("private handler detail")
		case "describe":
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected dispatch: %s", method)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out.Bytes(), []byte("private")) {
		t.Fatalf("handler detail leaked in %q", out.Bytes())
	}
	type key struct {
		id   string
		code int
	}
	want := map[key]bool{
		{"null", codeParseError}:                true,
		{"null", codeInvalidRequest}:            true,
		{`"params"`, codeInvalidParams}:         true,
		{"7", codeMethodNotFound}:               true,
		{`"domain"`, -32000}:                    true,
		{"9007199254740993", codeInternalError}: true,
		{`"success"`, 0}:                        true,
	}
	s := bufio.NewScanner(&out)
	for s.Scan() {
		var resp struct {
			Version string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  json.RawMessage `json:"result"`
			Error   *responseError  `json:"error"`
		}
		if err := json.Unmarshal(s.Bytes(), &resp); err != nil || resp.Version != version {
			t.Fatalf("invalid response %q: %v", s.Bytes(), err)
		}
		k := key{id: string(resp.ID)}
		if resp.Error != nil {
			k.code = resp.Error.Code
			if k.code == codePublicError && resp.Error.Message != "instance already exists" {
				t.Fatalf("unexpected public error: %q", s.Bytes())
			}
			if resp.Result != nil {
				t.Fatalf("error response also has a result: %q", s.Bytes())
			}
		} else if string(resp.Result) != "null" {
			t.Fatalf("expected null result: %q", s.Bytes())
		}
		if !want[k] {
			t.Fatalf("unexpected response %q", s.Bytes())
		}
		delete(want, k)
	}
	if s.Err() != nil || len(want) != 0 {
		t.Fatalf("missing responses %v, scanner error %v", want, s.Err())
	}
}

func TestClientExposesOnlyPublicRemoteMessages(t *testing.T) {
	for _, tt := range []struct {
		response string
		want     string
		public   bool
	}{
		{`{"code":-32000,"message":"instance already exists"}`, "instance already exists", true},
		{`{"code":-32603,"message":"private backend detail"}`, "rpc: remote error (-32603)", false},
		{`{"code":-32002,"message":"private backend detail"}`, "rpc: remote error (-32002)", false},
	} {
		_, reply, err := decodeReply([]byte(`{"jsonrpc":"2.0","id":1,"error":` + tt.response + `}`))
		var public PublicError
		if err != nil || reply.err == nil || reply.err.Error() != tt.want || errors.As(reply.err, &public) != tt.public {
			t.Fatalf("decodeReply(%s): %+v, %v", tt.response, reply, err)
		}
	}
}

func TestInputDoneBeforeDraining(t *testing.T) {
	requests, send := testPipe(t)
	responses, reply := testPipe(t)
	started := make(chan struct{})
	disconnected := make(chan struct{})
	served := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		defer reply.Close()
		served <- ServeWithInputDone(ctx, requests, reply, func(ctx context.Context, _ string, _ json.RawMessage) (any, error) {
			close(started)
			select {
			case <-disconnected:
				return "cleaned up", nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, func() { close(disconnected) })
	}()
	client := NewClient(responses, send)
	called := make(chan error, 1)
	go func() {
		var result string
		err := client.Call(ctx, "wait", nil, &result)
		if err == nil && result != "cleaned up" {
			err = fmt.Errorf("unexpected response %q", result)
		}
		called <- err
	}()
	receive(t, started)
	send.Close()
	if err := receive(t, called); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, served); err != nil {
		t.Fatal(err)
	}
}

func TestWriteFailureDoesNotReplay(t *testing.T) {
	responses, _ := testPipe(t)
	var writes atomic.Int32
	c := NewClient(responses, writerFunc(func(p []byte) (int, error) {
		writes.Add(1)
		return len(p) / 2, errors.New("private transport detail")
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range 2 {
		if err := c.Call(ctx, "describe", nil, nil); !errors.Is(err, errWrite) {
			t.Fatalf("call after write failure: %v", err)
		}
	}
	receive(t, c.Done())
	if n := writes.Load(); n != 1 {
		t.Fatalf("got %d writes, want one", n)
	}
}

func TestEOFWhileWaitingForReply(t *testing.T) {
	responses, reply := testPipe(t)
	var writes atomic.Int32
	c := NewClient(responses, writerFunc(func(p []byte) (int, error) {
		writes.Add(1)
		reply.Close()
		return len(p), nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.Call(ctx, "describe", nil, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("call interrupted by EOF: %v", err)
	}
	receive(t, c.Done())
	if n := writes.Load(); n != 1 {
		t.Fatalf("got %d writes, want one", n)
	}
}
