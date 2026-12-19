//go:build !linux

package slurm

import (
	"context"
	"errors"

	"farexec/internal/instance"
	"farexec/internal/jobs"
)

var errUnsupported = errors.New("Slurm execution is only supported on Linux")

type Backend struct{}

var _ jobs.Backend = (*Backend)(nil)

func New(*instance.Store, string, instance.ExecutorConfig, string) (*Backend, error) {
	return nil, errUnsupported
}

func (*Backend) Close() {}

func (*Backend) Start(context.Context, jobs.StartParams) (jobs.Snapshot, error) {
	return jobs.Snapshot{}, errUnsupported
}

func (*Backend) Poll(context.Context, jobs.PollParams) (jobs.Snapshot, error) {
	return jobs.Snapshot{}, errUnsupported
}

func (*Backend) Cancel(context.Context, jobs.JobParams) (jobs.Snapshot, error) {
	return jobs.Snapshot{}, errUnsupported
}

func (*Backend) List(context.Context, jobs.ListQuery) ([]jobs.Snapshot, error) {
	return nil, errUnsupported
}

func ArchiveCheck(context.Context, *instance.Store) instance.ArchiveCheck {
	return func(string) (func() error, error) { return nil, errUnsupported }
}
