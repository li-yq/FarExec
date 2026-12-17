package fileops

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxText      = 512 << 10
	maxPage      = 128 << 10
	defaultLimit = 200
)

var instanceName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

type params struct {
	path          string
	offset, limit int
	content       *string
	expected      *string
	edits         []json.RawMessage
	dryRun        bool
}

func decodeParams(method string, raw json.RawMessage) (params, error) {
	p := params{offset: 1, limit: defaultLimit}
	var instance string
	fields := map[string]any{"instance": &instance, "path": &p.path}
	switch method {
	case "fs.read":
		fields["offset"], fields["limit"] = &p.offset, &p.limit
	case "fs.write":
		fields["content"], fields["expected_version"] = &p.content, &p.expected
	case "fs.edit":
		fields["edits"], fields["expected_version"], fields["dry_run"] = &p.edits, &p.expected, &p.dryRun
	default:
		return p, errors.New("unknown file method")
	}
	if err := decodeObject(raw, fields); err != nil {
		return p, err
	}
	if !instanceName.MatchString(instance) {
		return p, errors.New("a valid instance name is required")
	}
	if !filepath.IsAbs(p.path) || strings.ContainsRune(p.path, 0) {
		return p, errors.New("path must be an absolute sandbox path")
	}
	for part := range strings.SplitSeq(p.path, "/") {
		if part == "." || part == ".." {
			return p, errors.New("path cannot contain dot segments")
		}
	}
	if p.offset < 1 || p.limit < 1 {
		return p, errors.New("offset and limit must be positive integers")
	}
	return p, nil
}

// Decode exact field names and reject duplicate fields and explicit nulls.
func decodeObject(raw []byte, fields map[string]any) error {
	raw = bytes.Trim(raw, " \t\r\n")
	if len(raw) == 0 || raw[0] != '{' || !json.Valid(raw) || !validJSONUnicode(raw) {
		return errors.New("file parameters must be a valid UTF-8 JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	_, _ = decoder.Token() // The object was validated above.
	for decoder.More() {
		key, _ := decoder.Token()
		name := key.(string)
		dst, ok := fields[name]
		if !ok {
			return errors.New("unknown or duplicate file parameter")
		}
		delete(fields, name)
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil || bytes.Equal(value, []byte("null")) || json.Unmarshal(value, dst) != nil {
			return errors.New("invalid file parameter: " + name)
		}
	}
	return nil
}

// encoding/json replaces invalid UTF-8 and unpaired UTF-16 surrogates with U+FFFD.
func validJSONUnicode(raw []byte) bool {
	if !utf8.Valid(raw) {
		return false
	}
	for {
		i := bytes.IndexByte(raw, '\\')
		if i < 0 {
			return true
		}
		raw = raw[i+1:]
		if raw[0] != 'u' {
			raw = raw[1:]
			continue
		}
		code, _ := strconv.ParseUint(string(raw[1:5]), 16, 16)
		raw = raw[5:]
		switch {
		case code >= 0xDC00 && code <= 0xDFFF:
			return false
		case code >= 0xD800 && code <= 0xDBFF:
			if len(raw) < 6 || raw[0] != '\\' || raw[1] != 'u' {
				return false
			}
			low, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
			if low < 0xDC00 || low > 0xDFFF {
				return false
			}
			raw = raw[6:]
		}
	}
}

var errTextSize = errors.New("text exceeds 512 KiB")

func validateText(text string) error {
	if len(text) > maxText {
		return errTextSize
	}
	if !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
		return errors.New("text must be valid UTF-8 without NUL bytes")
	}
	return nil
}
