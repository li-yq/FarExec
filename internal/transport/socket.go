package transport

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const TransferStatus = "FarExec-Status"

type Address struct {
	Network string
	Value   string
	Origin  string
}

func ParseAddress(raw string, listen bool) (Address, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") {
		return Address{}, errors.New("invalid socket address")
	}
	switch u.Scheme {
	case "unix":
		if u.Host == "" && filepath.IsAbs(u.Path) && !strings.ContainsRune(u.Path, 0) {
			return Address{"unix", filepath.Clean(u.Path), "http://farexec"}, nil
		}
	case "http":
		host, port, err := net.SplitHostPort(u.Host)
		n, portErr := strconv.ParseUint(port, 10, 16)
		if err == nil && portErr == nil && (listen || host != "" && n != 0) && (u.Path == "" || u.Path == "/") {
			host = strings.ToLower(host)
			if ip := net.ParseIP(host); ip != nil {
				host = ip.String()
			}
			addr := net.JoinHostPort(host, strconv.FormatUint(n, 10))
			return Address{"tcp", addr, (&url.URL{Scheme: "http", Host: addr}).String()}, nil
		}
	}
	return Address{}, errors.New("socket address must be http://host:port or unix:///absolute/path")
}

func ReadToken(value, file *string) (string, error) {
	if value != nil && file != nil {
		return "", errors.New("token and token file are mutually exclusive")
	}
	var token string
	switch {
	case file != nil:
		data, err := os.ReadFile(*file)
		if err != nil {
			return "", errors.New("cannot read token file")
		}
		token = string(data)
	case value != nil:
		token = *value
	default:
		return "", nil
	}
	token = strings.TrimSpace(token)
	if token == "" || len(token) > 8192 || strings.IndexFunc(token, func(r rune) bool { return r <= ' ' || r >= 127 }) >= 0 {
		return "", errors.New("token must contain 1 to 8192 printable ASCII characters without whitespace")
	}
	return token, nil
}

type Socket struct {
	Address Address
	client  *http.Client
	token   string
}

func NewSocket(address Address, token string) *Socket {
	dialer := &net.Dialer{KeepAlive: 30 * time.Second}
	tr := &http.Transport{DialContext: dialer.DialContext, IdleConnTimeout: 90 * time.Second, MaxIdleConnsPerHost: 8, DisableCompression: true}
	if address.Network == "unix" {
		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", address.Value)
		}
	}
	return &Socket{Address: address, token: token, client: &http.Client{
		Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (s *Socket) Close() { s.client.CloseIdleConnections() }

func (s *Socket) Do(req *http.Request) (*http.Response, error) {
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	return s.client.Do(req)
}
