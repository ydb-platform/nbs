package pools

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	pools_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// Base disks of zones that are not available stay in scheduling.
func TestScheduleBaseDisksTaskSkipsNotAvailableZones(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := &scheduleBaseDisksTask{
		scheduler: scheduler,
		storage:   storage,
		zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones:            []string{"zone-d"},
			UnavailableZones: []string{"zone-u"},
		}),
	}

	available := pools_storage.BaseDisk{
		ID:      "base-a",
		ImageID: "image",
		ZoneID:  "zone-a",
	}
	storage.On("TakeBaseDisksToSchedule", ctx).Return([]pools_storage.BaseDisk{
		available,
		{ID: "base-u", ImageID: "image", ZoneID: "zone-u"},
		{ID: "base-d", ImageID: "image", ZoneID: "zone-d"},
	}, nil).Once()

	scheduler.On(
		"ScheduleTask",
		headers.SetIncomingIdempotencyKey(ctx, "_base_disk_id_base-a"),
		"pools.CreateBaseDisk",
		"",
		mock.Anything,
	).Return("create", nil).Once()

	scheduled := available
	scheduled.CreateTaskID = "create"
	storage.On(
		"BaseDisksScheduled",
		ctx,
		[]pools_storage.BaseDisk{scheduled},
	).Return(nil).Once()

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
}
