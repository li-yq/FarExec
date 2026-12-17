package resource

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

// URI identifies a remote, an instance, or an absolute file path. A local file
// URI has an empty Remote and Instance. Path holds the decoded path.
type URI struct {
	Remote   string
	Instance string
	Path     string
}

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// Parse decodes a remote or file URI.
func Parse(raw string) (URI, error) {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok || strings.ContainsAny(raw, "?#") || strings.IndexFunc(raw, func(r rune) bool {
		return r < ' ' || r == 0x7f
	}) >= 0 {
		return URI{}, fmt.Errorf("invalid resource URI %q", raw)
	}

	authority, path, hasPath := strings.Cut(rest, "/")
	var u URI
	switch scheme {
	case "remote":
		u.Remote = authority
		if instance, remote, ok := strings.Cut(authority, "@"); ok {
			if !namePattern.MatchString(instance) {
				return URI{}, fmt.Errorf("invalid instance name %q", instance)
			}
			u.Instance, u.Remote = instance, remote
		}
		if !namePattern.MatchString(u.Remote) || u.Remote != strings.ToLower(u.Remote) {
			return URI{}, fmt.Errorf("invalid remote alias %q", u.Remote)
		}
		if u.Instance == "" && hasPath {
			return URI{}, errors.New("remote URI with a path requires an instance")
		}
	case "file":
		if authority != "" || !hasPath {
			return URI{}, errors.New("file URI requires an absolute path and an empty authority")
		}
	default:
		return URI{}, fmt.Errorf("unsupported resource URI scheme %q", scheme)
	}

	if hasPath {
		segments := strings.Split(path, "/")
		for i, segment := range segments {
			decoded, err := url.PathUnescape(segment)
			if err != nil || !utf8.ValidString(decoded) || strings.ContainsAny(decoded, "/\x00") || decoded == "." || decoded == ".." {
				return URI{}, fmt.Errorf("invalid resource path segment %q", segment)
			}
			segments[i] = decoded
		}
		u.Path = "/" + strings.Join(segments, "/")
	}
	return u, nil
}

func (u URI) String() string {
	path := (&url.URL{Path: u.Path}).EscapedPath()
	if u.Remote == "" {
		return "file://" + path
	}
	if u.Instance == "" {
		return "remote://" + u.Remote + path
	}
	return "remote://" + u.Instance + "@" + u.Remote + path
}
