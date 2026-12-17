// Package fileops implements file operations inside a FarExec sandbox.
package fileops

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

type readResult struct {
	Kind       string  `json:"kind"`
	Content    string  `json:"content"`
	Version    string  `json:"version"`
	Offset     int     `json:"offset"`
	Count      int     `json:"count"`
	Truncated  bool    `json:"truncated"`
	NextOffset int     `json:"next_offset,omitempty"`
	Entries    []entry `json:"entries"`
}

type entry struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

// Handle runs an operation inside the sandbox. For writes and edits, the
// process must be in the configured workdir and hold the instance writer lock.
func Handle(method string, raw json.RawMessage) (any, error) {
	p, err := decodeParams(method, raw)
	if err != nil {
		return nil, err
	}
	if method == "fs.read" {
		return read(p)
	}
	return change(method, p)
}

func version(text string) string {
	hash := sha256.Sum256([]byte(text))
	return hex.EncodeToString(hash[:])
}

func readText(file *os.File) (string, error) {
	data, err := io.ReadAll(io.LimitReader(file, maxText+1))
	if err != nil {
		return "", errors.New("cannot read file")
	}
	text := string(data)
	return text, validateText(text)
}

func read(p params) (any, error) {
	info, err := os.Stat(p.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("path does not exist")
		}
		return nil, errors.New("cannot access path")
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		return nil, errors.New("path must be a regular file or directory")
	}
	file, err := os.OpenFile(p.path, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, errors.New("cannot open path")
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, errors.New("cannot inspect path")
	}
	result := readResult{Offset: p.offset, Entries: []entry{}}
	switch {
	case info.IsDir():
		result.Kind = "dir"
		err = readDirectory(file, p.limit, &result)
	case info.Mode().IsRegular():
		result.Kind = "file"
		err = readPage(file, p.limit, &result)
	default:
		err = errors.New("path must be a regular file or directory")
	}
	if err != nil {
		return nil, err
	}
	if result.Truncated {
		result.NextOffset = result.Offset + result.Count
	}
	return result, nil
}

func readPage(file *os.File, limit int, result *readResult) error {
	text, err := readText(file)
	if err != nil {
		return err
	}
	result.Version = version(text)
	lineNumber := 0
	var page strings.Builder
	for line := range strings.SplitAfterSeq(text, "\n") {
		if line == "" { // Empty files and the position after a final LF have no line.
			break
		}
		lineNumber++
		if lineNumber < result.Offset {
			continue
		}
		if len(line) > maxPage && result.Count == 0 {
			return errors.New("line exceeds the 128 KiB read page limit")
		}
		if result.Count == limit || page.Len()+len(line) > maxPage {
			result.Truncated = true
			break
		}
		page.WriteString(line)
		result.Count++
	}
	result.Content = page.String()
	return nil
}

func readDirectory(file *os.File, limit int, result *readResult) error {
	entries, err := file.ReadDir(-1)
	if err != nil {
		return errors.New("cannot list directory")
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	start := min(result.Offset-1, len(entries))
	size := 2 // JSON array brackets.
	for _, item := range entries[start:] {
		if result.Count == limit {
			result.Truncated = true
			break
		}
		if !utf8.ValidString(item.Name()) {
			return errors.New("directory entry name is not valid UTF-8")
		}
		item := entry{Name: item.Name(), Kind: entryKind(item.Type())}
		encoded, _ := json.Marshal(item)
		size += len(encoded) + 1 // Allow for the comma between entries.
		if size > maxPage {
			result.Truncated = true
			break
		}
		result.Entries = append(result.Entries, item)
		result.Count++
	}
	return nil
}

func entryKind(mode os.FileMode) string {
	switch {
	case mode.IsRegular():
		return "file"
	case mode.IsDir():
		return "dir"
	case mode&os.ModeSymlink != 0:
		return "symlink"
	default:
		return "other"
	}
}
