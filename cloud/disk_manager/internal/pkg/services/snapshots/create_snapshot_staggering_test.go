package snapshots

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	cells_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
)

func TestSnapshotStaggeringLeavesRunnerFree(t *testing.T) {
	// The reference vector in TestCreateSnapshotStaggeringWindow gives
	// 7.587504460s modulo 8s. Allow many polls before the deadline.
	const window = "8s"
	const poll = "100ms"
	const timeout = time.Minute

	base := test.NewContext()
	db, err := persistence.NewYDBClient(base, &persistence_config.PersistenceConfig{
		Endpoint: proto.String(fmt.Sprintf("localhost:%s", os.Getenv("DISK_MANAGER_RECIPE_YDB_PORT"))),
		Database: proto.String("/Root"),
	}, empty.NewRegistry())
	require.NoError(t, err)
	defer db.Close(base)
	ctx, cancel := context.WithTimeout(base, timeout)
	defer cancel()

	cfg := &tasks_config.TasksConfig{
		StorageFolder:                  proto.String(t.Name()),
		RegularSystemTasksEnabled:      proto.Bool(false),
		RunnersCount:                   proto.Uint64(1),
		StalkingRunnersCount:           proto.Uint64(0),
		PollForTasksPeriodMin:          proto.String(poll),
		PollForTasksPeriodMax:          proto.String(poll),
		PollForTaskUpdatesPeriod:       proto.String(poll),
		DelayedTasksPromotionPeriodMin: proto.String(poll),
		DelayedTasksPromotionPeriodMax: proto.String(poll),
	}
	require.NoError(t, storage.CreateYDBTables(ctx, cfg, db, false))
	store, err := storage.NewStorage(cfg, empty.NewRegistry(), db)
	require.NoError(t, err)
	registry := tasks.NewRegistry()
	scheduler, err := tasks.NewScheduler(ctx, registry, store, cfg, empty.NewRegistry())
	require.NoError(t, err)

	disk := &types.Disk{ZoneId: "zone", DiskId: "disk"}
	selector := cells_mocks.NewCellSelectorMock()
	meta := resources_mocks.NewStorageMock()
	factory := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	selector.On("ReplaceZoneIdWithCellIdInDiskMeta", mock.Anything, meta, mock.Anything).
		Return(disk, nil)
	factory.On("GetClient", mock.Anything, disk.ZoneId).Return(client, nil)
	// Observe the first call even if it finishes before the test reads YDB.
	firstDescribe := make(chan time.Time, 1)
	var once sync.Once
	client.On("Describe", mock.Anything, disk.DiskId).Run(func(mock.Arguments) {
		once.Do(func() { firstDescribe <- time.Now() })
	}).Return(nbs.DiskParams{}, nil)
	// Take the already-created path to finish without running a dataplane.
	meta.On("CreateSnapshot", mock.Anything, mock.Anything).
		Return(resources.SnapshotMeta{Ready: true, CheckpointID: "snapshot"}, nil)
	client.On("DeleteCheckpointData", mock.Anything, disk.DiskId, "snapshot").Return(nil)

	require.NoError(t, registry.RegisterForExecution("snapshots.CreateSnapshotFromDisk", func() tasks.Task {
		return &createSnapshotFromDiskTask{
			scheduler:    scheduler,
			storage:      meta,
			nbsFactory:   factory,
			cellSelector: selector,
		}
	}))
	svc, err := NewService(scheduler, &config.SnapshotsConfig{
		CreateSnapshotStaggeringWindow: proto.String(window),
	})
	require.NoError(t, err)
	require.NoError(t, tasks.StartRunners(ctx, store, registry, empty.NewRegistry(), cfg, "localhost"))

	id, err := svc.CreateSnapshot(headers.SetIncomingIdempotencyKey(ctx, "request-0"), &api.CreateSnapshotRequest{
		Src:        &api.DiskId{ZoneId: disk.ZoneId, DiskId: disk.DiskId},
		SnapshotId: "snapshot",
	})
	require.NoError(t, err)
	pending, err := store.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, storage.TaskStatusReadyToRunDelayed, pending.Status)

	blank, err := scheduler.ScheduleBlankTask(headers.SetIncomingIdempotencyKey(ctx, "blank"))
	require.NoError(t, err)
	_, err = scheduler.WaitTaskSync(ctx, blank, timeout)
	require.NoError(t, err)
	ordinary, err := store.GetTask(ctx, blank)
	require.NoError(t, err)
	require.True(t, ordinary.EndedAt.Before(pending.AvailableAt))

	_, err = scheduler.WaitTaskSync(ctx, id, timeout)
	require.NoError(t, err)
	finished, err := store.GetTask(ctx, id)
	require.NoError(t, err)
	require.False(t, finished.FirstRunStartedAt.Before(pending.AvailableAt))
	select {
	case at := <-firstDescribe:
		require.False(t, at.Before(pending.AvailableAt))
	default:
		t.Fatal("snapshot creation never called Describe")
	}
	mock.AssertExpectationsForObjects(t, selector, meta, factory, client)
}
