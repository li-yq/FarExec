package fileops

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

const maxDiff = 8 << 10

type replacement struct {
	old, new   string
	start, end int
}

func decodeEdits(raw []json.RawMessage) ([]replacement, error) {
	if len(raw) == 0 {
		return nil, errors.New("edits must be a nonempty array")
	}
	edits := make([]replacement, 0, len(raw))
	for _, value := range raw {
		var old string
		var newText *string
		if err := decodeObject(value, map[string]any{"oldText": &old, "newText": &newText}); err != nil {
			return nil, err
		}
		if old == "" || newText == nil {
			return nil, errors.New("each edit requires nonempty oldText and explicit newText")
		}
		if err := validateText(old); err != nil {
			return nil, err
		}
		if err := validateText(*newText); err != nil {
			return nil, err
		}
		edits = append(edits, replacement{old: old, new: *newText})
	}
	return edits, nil
}

func applyEdits(original string, edits []replacement) (string, string, bool, error) {
	size := len(original)
	for i := range edits {
		edit := &edits[i]
		edit.start = strings.Index(original, edit.old)
		if edit.start < 0 {
			return "", "", false, fmt.Errorf("edit %d: oldText was not found", i+1)
		}
		if strings.Contains(original[edit.start+1:], edit.old) {
			return "", "", false, fmt.Errorf("edit %d: oldText must match exactly once", i+1)
		}
		edit.end = edit.start + len(edit.old)
		size += len(edit.new) - len(edit.old)
	}
	slices.SortFunc(edits, func(a, b replacement) int { return a.start - b.start })
	end := 0
	for _, edit := range edits {
		if edit.start < end {
			return "", "", false, errors.New("edit matches overlap")
		}
		end = edit.end
	}
	if size > maxText {
		return "", "", false, errTextSize
	}
	var projected strings.Builder
	projected.Grow(size)
	end = 0
	for _, edit := range edits {
		projected.WriteString(original[end:edit.start])
		projected.WriteString(edit.new)
		end = edit.end
	}
	projected.WriteString(original[end:])
	if projected.String() == original {
		return original, "", false, nil
	}
	diff, truncated := editDiff(original, edits)
	return projected.String(), diff, truncated, nil
}

func editDiff(original string, edits []replacement) (string, bool) {
	const marker = "\n[diff truncated]\n"
	var diff strings.Builder
	line, previous := 1, 0
	for _, edit := range edits {
		if edit.old == edit.new {
			continue
		}
		line += strings.Count(original[previous:edit.start], "\n")
		previous = edit.start
		hunk := fmt.Sprintf("@@ line %d, byte %d @@\n-%q\n+%q\n", line, edit.start+1, edit.old, edit.new)
		remaining := maxDiff - diff.Len() - len(marker)
		if len(hunk) > remaining {
			for remaining > 0 && !utf8.RuneStart(hunk[remaining]) {
				remaining--
			}
			diff.WriteString(hunk[:remaining])
			diff.WriteString(marker)
			return diff.String(), true
		}
		diff.WriteString(hunk)
	}
	return diff.String(), false
}
