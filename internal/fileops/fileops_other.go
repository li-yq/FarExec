//go:build !linux

package fileops

import (
	"encoding/json"
	"errors"
)

func Handle(string, json.RawMessage) (any, error) {
	return nil, errors.New("sandbox file operations require Linux")
}
