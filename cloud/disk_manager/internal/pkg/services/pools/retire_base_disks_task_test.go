package pools

import (
	"testing"

	"github.com/golang/protobuf/proto"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/protos"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	zones_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones/mocks"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func newRetireBaseDisksTask(
	storage *storage_mocks.StorageMock,
	scheduler *tasks_mocks.SchedulerMock,
	disabledZones ...string,
) *retireBaseDisksTask {

	return &retireBaseDisksTask{
		scheduler: scheduler,
		storage:   storage,
		zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones: disabledZones,
		}),
		request: &protos.RetireBaseDisksRequest{
			ImageId:          "image",
			ZoneId:           "zone",
			UseBaseDiskAsSrc: true,
		},
		state: &protos.RetireBaseDisksTaskState{},
	}
}

// Retiring is skipped in a disabled zone: it would need new base disks there.
func TestRetireBaseDisksTaskInDisabledZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := newRetireBaseDisksTask(storage, scheduler, "zone")

	err := task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
}

func TestRetireBaseDisksTaskInAvailableZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := newRetireBaseDisksTask(storage, scheduler, "other-zone")
	task.request.UseBaseDiskAsSrc = false

	execCtx.On("GetTaskID").Return("retire")
	storage.On("LockPool", ctx, "image", "zone", "retire").
		Return(false, assert.AnError).Once()

	err := task.Run(ctx, execCtx)
	require.ErrorIs(t, err, assert.AnError)
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
}

// Retiring in a temporarily unavailable zone is queued until the zone comes
// back.
func TestRetireBaseDisksTaskInUnavailableZone(t *testing.T) {
	ctx := newContext()
	storage := storage_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	queue := zones_mocks.NewDeletionQueueMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	task := newRetireBaseDisksTask(storage, scheduler)
	task.zonePolicy = zones.NewPolicy(&server_config.DisabledZonesConfig{
		UnavailableZones: []string{"zone"},
	})
	task.deletionQueue = queue

	request, err := proto.Marshal(task.request)
	require.NoError(t, err)

	queue.On("Put", ctx, zones.DeletionEntry{
		ZoneID:  "zone",
		Kind:    zones.DeletionKindRetireBaseDisks,
		ID:      "image",
		Payload: zones.DeletionPayload{Request: request},
	}).Return(nil).Once()

	err = task.Run(ctx, execCtx)
	require.NoError(t, err)
	mock.AssertExpectationsForObjects(t, storage, scheduler, queue, execCtx)
}
