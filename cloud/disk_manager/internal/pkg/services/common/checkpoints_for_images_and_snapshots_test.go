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

// The checkpoint of a disabled zone is gone together with it.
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
	mock.AssertExpectationsForObjects(t, scheduler, underlyingFactory)
}
