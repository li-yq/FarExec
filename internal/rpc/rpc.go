// Package rpc implements JSON-RPC 2.0 over JSON Lines streams.
package rpc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

const (
	version = "2.0"
	maxLine = MaxMessageSize

	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
	codePublicError    = -32000
	codeResponseTooBig = -32001
)

// ErrMethodNotFound identifies a method the server does not implement.
var ErrMethodNotFound = errors.New("rpc: method not found")

// PublicError is a domain error whose message is safe to send to the caller.
type PublicError string

func (e PublicError) Error() string { return string(e) }

var (
	errLineTooLong = errors.New("rpc: encoded line exceeds 4 MiB")
	errEncode      = errors.New("rpc: cannot encode message")
	errRead        = errors.New("rpc: read failed")
	errWrite       = errors.New("rpc: write failed")
)

// MaxMessageSize excludes the framing newline.
const MaxMessageSize = 4 << 20

type request struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  *string         `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func scanLines(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(nil, maxLine+2) // Allow a full line followed by CRLF.
	return s
}

func scanError(s *bufio.Scanner) error {
	switch s.Err() {
	case nil:
		return nil
	case bufio.ErrTooLong:
		return errLineTooLong
	default:
		return errRead
	}
}

func encodeLine(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, errEncode
	}
	if buf.Len()-1 > maxLine {
		return nil, errLineTooLong
	}
	return buf.Bytes(), nil
}

func writeLine(w io.Writer, line []byte) error {
	if n, err := w.Write(line); err != nil || n != len(line) {
		return errWrite
	}
	return nil
}

// validID expects a value already validated by the JSON decoder.
func validID(id json.RawMessage) bool {
	switch id[0] {
	case '"', 'n', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return true
	default:
		return false
	}
}

func structured(params json.RawMessage) bool {
	return params[0] == '{' || params[0] == '['
}
