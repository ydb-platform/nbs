package common

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// Checkpoints of a disabled zone are gone together with it.
func TestCancelCheckpointCreationInDisabledZone(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()
	underlyingFactory := nbs_mocks.NewFactoryMock()

	nbsFactory := zones.NewNBSFactory(
		underlyingFactory,
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones: []string{"zone"},
		}),
	)
	nbsClient, err := nbsFactory.GetClient(ctx, "zone")
	require.NoError(t, err)

	checkpointID, err := CancelCheckpointCreation(
		ctx,
		scheduler,
		nbsClient,
		&types.Disk{ZoneId: "zone", DiskId: "disk"},
		"snapshot",
		"task",
		true, // retryBrokenDRBasedDiskCheckpoint
	)
	require.NoError(t, err)
	require.Empty(t, checkpointID)
	mock.AssertExpectationsForObjects(t, scheduler, underlyingFactory)
}
