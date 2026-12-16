package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// The checkpoint of a disabled zone is gone together with it.
func TestCancelCheckpointCreationInDisabledZone(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()
	nbsFactory := nbs_mocks.NewFactoryMock()

	nbsFactory.On("GetClient", ctx, "zone").
		Return(nil, zones.NewZoneError("zone", zones.Disabled)).Once()

	checkpointID, err := CancelCheckpointCreation(
		ctx,
		scheduler,
		nbsFactory,
		&types.Disk{ZoneId: "zone", DiskId: "disk"},
		"snapshot",
		"task",
		true, // retryBrokenDRBasedDiskCheckpoint
	)
	require.NoError(t, err)
	require.Empty(t, checkpointID)
	mock.AssertExpectationsForObjects(t, scheduler, nbsFactory)
}
