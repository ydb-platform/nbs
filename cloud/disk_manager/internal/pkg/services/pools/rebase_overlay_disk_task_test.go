package pools

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	pools_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// The overlay disk of a disabled zone is gone, so the rebase only moves its
// slot in the metadata. Otherwise retiring of its base disk would never end.
func TestRebaseOverlayDiskTaskInDisabledZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	underlyingFactory := nbs_mocks.NewFactoryMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("rebase")

	task := &rebaseOverlayDiskTask{
		storage: storage,
		nbsFactory: zones.NewNBSFactory(
			underlyingFactory,
			zones.NewPolicy(&server_config.DisabledZonesConfig{
				Zones: []string{"zone"},
			}),
			nil, // deletionQueue
		),
		request: &protos.RebaseOverlayDiskRequest{
			OverlayDisk:      &types.Disk{ZoneId: "zone", DiskId: "overlay"},
			BaseDiskId:       "base",
			TargetBaseDiskId: "target",
			SlotGeneration:   3,
		},
		state: &protos.RebaseOverlayDiskTaskState{},
	}

	info := pools_storage.RebaseInfo{
		OverlayDisk:      task.request.OverlayDisk,
		BaseDiskID:       "base",
		TargetBaseDiskID: "target",
		SlotGeneration:   3,
	}
	storage.On("OverlayDiskRebasing", ctx, info).Return(nil).Once()
	storage.On("OverlayDiskRebased", ctx, info).Return(nil).Once()

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, underlyingFactory)
}

// The overlay disk of a temporarily unavailable zone comes back with the
// zone, so the rebase waits for that.
func TestRebaseOverlayDiskTaskInUnavailableZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	underlyingFactory := nbs_mocks.NewFactoryMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("rebase")

	task := &rebaseOverlayDiskTask{
		storage: storage,
		nbsFactory: zones.NewNBSFactory(
			underlyingFactory,
			zones.NewPolicy(&server_config.DisabledZonesConfig{
				UnavailableZones: []string{"zone"},
			}),
			nil, // deletionQueue
		),
		request: &protos.RebaseOverlayDiskRequest{
			OverlayDisk:      &types.Disk{ZoneId: "zone", DiskId: "overlay"},
			BaseDiskId:       "base",
			TargetBaseDiskId: "target",
		},
		state: &protos.RebaseOverlayDiskTaskState{},
	}

	storage.On("OverlayDiskRebasing", ctx, pools_storage.RebaseInfo{
		OverlayDisk:      task.request.OverlayDisk,
		BaseDiskID:       "base",
		TargetBaseDiskID: "target",
	}).Return(nil).Once()

	err := task.Run(ctx, execCtx)
	require.True(
		t,
		task_errors.Is(err, task_errors.NewInterruptExecutionError()),
		"%v",
		err,
	)
	mock.AssertExpectationsForObjects(t, storage, underlyingFactory)
}
