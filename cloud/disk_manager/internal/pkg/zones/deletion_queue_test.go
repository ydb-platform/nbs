package zones

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type testQueue struct {
	DeletionQueue
	entries []DeletionEntry
	putErr  error
}

func (q *testQueue) Put(ctx context.Context, entry DeletionEntry) error {
	if q.putErr != nil {
		return q.putErr
	}

	q.entries = append(q.entries, entry)
	return nil
}

////////////////////////////////////////////////////////////////////////////////

func TestDeferDeletion(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	entry := DeletionEntry{ZoneID: "zone-u", Kind: DeletionKindDisk, ID: "disk"}

	queue := &testQueue{}
	require.NoError(t, DeferDeletion(ctx, queue, entry))
	require.Equal(t, []DeletionEntry{entry}, queue.entries)

	// A failure to save the deletion is retried.
	err := DeferDeletion(ctx, &testQueue{putErr: assertError{}}, entry)
	require.Error(t, err)
	require.True(t, errors.CanRetry(err), "%v", err)

	// Without a queue the deletion can't be deferred at all.
	err = DeferDeletion(ctx, nil, entry)
	require.Error(t, err)
	require.False(t, errors.CanRetry(err), "%v", err)
}
