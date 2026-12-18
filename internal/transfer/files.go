package transfer

import (
	"errors"
	"fmt"
	"strings"
)

// ValidateFiles checks a list of literal, relative tar member paths.
func ValidateFiles(files []string) error {
	if len(files) == 0 {
		return errors.New("files must not be empty")
	}
	for i, name := range files {
		if name == "" || strings.HasPrefix(name, "/") || strings.ContainsRune(name, 0) {
			return fmt.Errorf("files[%d] must be a nonempty relative path without NUL", i)
		}
		for part := range strings.SplitSeq(name, "/") {
			if part == ".." {
				return fmt.Errorf("files[%d] contains a '..' path segment", i)
			}
		}
	}
	return nil
}
