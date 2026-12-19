//go:build !linux

package instance

import (
	"errors"
	"os/exec"
)

var errUnsupported = errors.New("bwrap instances require Linux")

func (s *Store) initRoot() error { return errUnsupported }

func (s *Store) create(string, string) (record, error) { return record{}, errUnsupported }

func (s *Store) list(bool) (instanceList, error) { return instanceList{}, errUnsupported }

func (s *Store) JobInstanceDir(string, bool) (string, error) { return "", errUnsupported }

func (s *Store) JobInstances() ([]string, error) { return nil, errUnsupported }

func (s *Store) change(string, *string, ArchiveCheck) (record, error) {
	return record{}, errUnsupported
}

func (s *Store) Command(string, string, []string) (*exec.Cmd, func(), error) {
	return nil, nil, errUnsupported
}

func (s *Store) FileCommand(string, bool) (*exec.Cmd, func(), error) {
	return nil, nil, errUnsupported
}

func (s *Store) PullCommand(string, string, []string) (*exec.Cmd, func(), error) {
	return nil, nil, errUnsupported
}

func (s *Store) PushCommand(string, string, bool) (*exec.Cmd, func(), error) {
	return nil, nil, errUnsupported
}

func RunTarHelper(string, bool) error { return errUnsupported }

func IsFileHelper() bool { return false }
