package pools

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func newZonePolicy(disabled ...string) *zones.Policy {
	return zones.NewPolicy(&server_config.DisabledZonesConfig{Zones: disabled})
}

func newZonePolicyWithUnavailable(unavailable ...string) *zones.Policy {
	return zones.NewPolicy(&server_config.DisabledZonesConfig{
		UnavailableZones: unavailable,
	})
}

////////////////////////////////////////////////////////////////////////////////

// The overlay disk of a disabled zone is gone together with the zone, so the
// task has nothing to rebase: it does not go to the storage or to NBS and does
// not wait for the target base disk, which is never going to be created.
func TestRebaseOverlayDiskTaskInDisabledZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	nbsFactory := nbs_mocks.NewFactoryMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := &rebaseOverlayDiskTask{
		storage:    storage,
		nbsFactory: nbsFactory,
		zonePolicy: newZonePolicy("zone"),
		request: &protos.RebaseOverlayDiskRequest{
			OverlayDisk:      &types.Disk{ZoneId: "zone", DiskId: "overlay"},
			BaseDiskId:       "base",
			TargetBaseDiskId: "target",
			SlotGeneration:   3,
		},
		state: &protos.RebaseOverlayDiskTaskState{},
	}

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, nbsFactory, execCtx)
}

// The overlay disk of a temporarily unavailable zone comes back together with
// the zone, so the rebase waits for that.
func TestRebaseOverlayDiskTaskInUnavailableZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	nbsFactory := nbs_mocks.NewFactoryMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := &rebaseOverlayDiskTask{
		storage:    storage,
		nbsFactory: nbsFactory,
		zonePolicy: newZonePolicyWithUnavailable("zone"),
		request: &protos.RebaseOverlayDiskRequest{
			OverlayDisk:      &types.Disk{ZoneId: "zone", DiskId: "overlay"},
			BaseDiskId:       "base",
			TargetBaseDiskId: "target",
		},
		state: &protos.RebaseOverlayDiskTaskState{},
	}

	err := task.Run(ctx, execCtx)
	require.True(
		t,
		task_errors.Is(err, task_errors.NewInterruptExecutionError()),
		"%v",
		err,
	)
	mock.AssertExpectationsForObjects(t, storage, nbsFactory, execCtx)
}
