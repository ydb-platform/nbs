package disks

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cells_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/mocks"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	disks_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	pools_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

var createDiskTaskTypes = []string{
	"disks.CreateEmptyDisk",
	"disks.CreateOverlayDisk",
	"disks.CreateDiskFromImage",
	"disks.CreateDiskFromSnapshot",
}

type createDiskDisabledZonesTest struct {
	t            *testing.T
	ctx          context.Context
	storage      *storage_mocks.StorageMock
	scheduler    *tasks_mocks.SchedulerMock
	poolService  *pools_mocks.ServiceMock
	nbsFactory   *nbs_mocks.FactoryMock
	nbsClient    *nbs_mocks.ClientMock
	cellSelector *cells_mocks.CellSelectorMock
	execCtx      *tasks_mocks.ExecutionContextMock
	params       *protos.CreateDiskParams
}

func newCreateDiskDisabledZonesTest(t *testing.T) *createDiskDisabledZonesTest {
	t.Helper()
	f := &createDiskDisabledZonesTest{
		t: t,
		ctx: logging.SetLogger(
			context.Background(),
			logging.NewStderrLogger(logging.WarnLevel),
		),
		storage:      storage_mocks.NewStorageMock(),
		scheduler:    tasks_mocks.NewSchedulerMock(),
		poolService:  pools_mocks.NewServiceMock(),
		nbsFactory:   nbs_mocks.NewFactoryMock(),
		nbsClient:    nbs_mocks.NewClientMock(),
		cellSelector: cells_mocks.NewCellSelectorMock(),
		execCtx:      tasks_mocks.NewExecutionContextMock(),
		params: &protos.CreateDiskParams{
			Disk: &types.Disk{DiskId: "disk", ZoneId: "zone-a"},
			Kind: types.DiskKind_DISK_KIND_SSD,
		},
	}
	f.execCtx.On("GetTaskID").Return("toplevel_task_id").Maybe()
	for _, m := range []*mock.Mock{
		&f.storage.Mock, &f.scheduler.Mock, &f.poolService.Mock,
		&f.nbsFactory.Mock, &f.nbsClient.Mock, &f.cellSelector.Mock,
		&f.execCtx.Mock,
	} {
		m.Test(t)
		t.Cleanup(func() { m.AssertExpectations(t) })
	}
	return f
}

func (f *createDiskDisabledZonesTest) newTask(
	taskType string,
	disabledZones *common.DisabledZones,
	state []byte,
) tasks.Task {

	f.t.Helper()
	registry := tasks.NewRegistry()
	f.scheduler.On("ScheduleRegularTasks", f.ctx, "disks.ClearDeletedDisks", mock.Anything).Once()
	require.NoError(f.t, RegisterForExecution(
		f.ctx, &disks_config.DisksConfig{}, nil, disabledZones, "proxy-",
		f.storage, nil, registry, f.scheduler, f.poolService,
		f.nbsFactory, f.cellSelector,
	))

	var request proto.Message
	switch taskType {
	case "disks.CreateEmptyDisk":
		request = f.params
	case "disks.CreateOverlayDisk":
		request = &protos.CreateOverlayDiskRequest{Params: f.params, SrcImageId: "image"}
	case "disks.CreateDiskFromImage":
		request = &protos.CreateDiskFromImageRequest{Params: f.params, SrcImageId: "image"}
	case "disks.CreateDiskFromSnapshot":
		request = &protos.CreateDiskFromSnapshotRequest{Params: f.params, SrcSnapshotId: "snapshot"}
	default:
		f.t.Fatalf("unexpected task type %q", taskType)
	}
	requestBytes, err := proto.Marshal(request)
	require.NoError(f.t, err)
	task, err := registry.NewTask(taskType)
	require.NoError(f.t, err)
	require.NoError(f.t, task.Load(requestBytes, state))
	return task
}
