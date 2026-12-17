package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

func TestCheckRestoreState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  snapshotStatus
		creator string
		ready   bool
		fails   bool
	}{
		{name: "ready same owner", status: snapshotStatusReady, creator: "owner", ready: true},
		{name: "ready another owner", status: snapshotStatusReady, creator: "other", ready: true},
		{name: "creating same owner", status: snapshotStatusCreating, creator: "owner"},
		{name: "creating another owner", status: snapshotStatusCreating, creator: "other", fails: true},
		{name: "deleting same owner", status: snapshotStatusDeleting, creator: "owner", fails: true},
		{name: "deleting another owner", status: snapshotStatusDeleting, creator: "other", fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready, err := checkRestoreState(
				snapshotState{
					id:           "snapshot",
					status:       tc.status,
					createTaskID: tc.creator,
				},
				"owner",
			)

			require.Equal(t, tc.ready, ready)

			if tc.fails {
				require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
			} else {
				require.NoError(t, err)
			}
		})
	}
}
