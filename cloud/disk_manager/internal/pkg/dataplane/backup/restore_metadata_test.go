package backup

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func restoreMetadataTestContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.InfoLevel),
	)
}

func TestRestoreMetadataBatchesAndReadErrors(t *testing.T) {
	ctx := restoreMetadataTestContext()
	sources := []string{"one", "bad", "two", "three"}
	reads := make(map[string]int)
	var mutex sync.Mutex
	var batches [][]string
	read := func(ctx context.Context, id string) (string, error) {
		mutex.Lock()
		reads[id]++
		mutex.Unlock()
		if id == "bad" {
			return "", errors.NewRetriableErrorf("S3 unavailable")
		}

		return id, nil
	}

	write := func(ctx context.Context, batch []string) error {
		batches = append(batches, append([]string(nil), batch...))
		return nil
	}

	err := RestoreMetadata(ctx, sources, 3, 2, read, write)
	require.Error(t, err)
	require.True(t, errors.CanRetry(err))
	require.Len(t, batches, 2)
	require.Len(t, batches[0], 2)
	require.Len(t, batches[1], 1)
	require.ElementsMatch(
		t,
		[]string{"one", "two", "three"},
		append(append([]string(nil), batches[0]...), batches[1]...),
	)

	require.Equal(
		t,
		map[string]int{
			"one":   1,
			"two":   1,
			"three": 1,
			"bad":   1,
		},
		reads,
	)
}

func TestRestoreMetadataWorkerLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		restoreMetadataTestContext(),
		5*time.Second,
	)
	defer cancel()
	started := make(chan struct{}, 6)
	release := make(chan struct{})
	var mutex sync.Mutex
	active, maximum := 0, 0
	read := func(ctx context.Context, id string) (string, error) {
		mutex.Lock()
		active++
		if active > maximum {
			maximum = active
		}

		mutex.Unlock()
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}

		mutex.Lock()
		active--
		mutex.Unlock()
		return id, nil
	}

	result := make(chan error, 1)
	go func() {
		result <- RestoreMetadata(
			ctx,
			[]string{"one", "two", "three", "four", "five", "six"},
			3,
			2,
			read,
			func(context.Context, []string) error { return nil },
		)
	}()
	for i := 0; i < 3; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("workers did not start concurrently")
		}
	}

	mutex.Lock()
	running := active
	mutex.Unlock()
	require.Equal(t, 3, running)
	close(release)
	require.NoError(t, <-result)
	require.Equal(t, 3, maximum)
	require.Zero(t, active)
}

func TestRestoreMetadataWriteErrorStopsWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		restoreMetadataTestContext(),
		5*time.Second,
	)
	defer cancel()
	expected := errors.NewRetriableErrorf("YDB unavailable")
	read := func(ctx context.Context, id string) (string, error) {
		if id == "ready" {
			return id, nil
		}

		<-ctx.Done()
		return "", ctx.Err()
	}

	err := RestoreMetadata(
		ctx,
		[]string{"ready", "blocked", "waiting"},
		3,
		1,
		read,
		func(context.Context, []string) error { return expected },
	)
	require.Same(t, expected, err)
	require.NoError(t, ctx.Err())
}

func TestRestoreMetadataFinalBatchError(t *testing.T) {
	expected := errors.NewRetriableErrorf("YDB unavailable")
	err := RestoreMetadata(
		restoreMetadataTestContext(),
		[]string{"one"},
		2,
		100,
		func(ctx context.Context, id string) (string, error) { return id, nil },
		func(context.Context, []string) error { return expected },
	)
	require.Same(t, expected, err)
}

func TestRestoreMetadataRetryAfterPartialWrite(t *testing.T) {
	expected := errors.NewRetriableErrorf("YDB unavailable")
	existing := []string{}
	writes := 0
	read := func(ctx context.Context, id string) (string, error) {
		return id, nil
	}

	sources := []string{"one", "two", "three"}
	write := func(ctx context.Context, batch []string) error {
		writes++
		if writes == 2 {
			return expected
		}

		existing = append(existing, batch...)
		return nil
	}

	require.Same(
		t,
		expected,
		RestoreMetadata(
			restoreMetadataTestContext(),
			sources,
			1,
			1,
			read,
			write,
		),
	)
	require.Equal(t, []string{"one"}, existing)
	require.NoError(
		t,
		RestoreMetadata(
			restoreMetadataTestContext(),
			sources[1:],
			1,
			1,
			read,
			write,
		),
	)
	require.ElementsMatch(t, sources, existing)
}

func TestRestoreMetadataCancellationAndConfiguration(t *testing.T) {
	ctx, cancel := context.WithCancel(restoreMetadataTestContext())
	cancel()
	err := RestoreMetadata(
		ctx,
		[]string{"one"},
		2,
		2,
		func(ctx context.Context, id string) (string, error) { return id, nil },
		func(context.Context, []string) error { return nil },
	)
	require.ErrorIs(t, err, context.Canceled)
	for _, options := range [][2]int{{0, 1}, {1, 0}, {-1, 1}, {1, -1}} {
		t.Run(
			fmt.Sprint(options),
			func(t *testing.T) {
				err := RestoreMetadata[string](
					restoreMetadataTestContext(),
					nil,
					options[0],
					options[1],
					nil,
					nil,
				)
				require.Error(t, err)
			},
		)
	}
}
