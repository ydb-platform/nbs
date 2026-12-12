package disks

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	disks_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type transferWorkerContext struct {
	*preparationLockedExecutionContext
	tx        *persistence.Transaction
	commitErr error
	save      func() ([]byte, error)
	committed []byte
}

func (c *transferWorkerContext) SaveStateWithPreparation(
	ctx context.Context,
	prepare transferPreparation,
) error {

	state, err := c.save()
	require.NoError(c.t, err)
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if err := prepare(ctx, c.tx); err != nil {
		return err
	}

	if c.commitErr == nil {
		c.committed = state
	}

	return c.commitErr
}

type transferWorkerTest struct {
	*transferFinishTest
	source *nbs_mocks.ClientMock
	worker *transferWorkerContext
}

func newTransferWorkerTest(t *testing.T) *transferWorkerTest {
	t.Helper()
	e := &transferWorkerTest{
		transferFinishTest: newTransferFinishTest(t),
		source:             nbs_mocks.NewClientMock(),
	}

	e.worker = &transferWorkerContext{
		preparationLockedExecutionContext: &preparationLockedExecutionContext{
			ExecutionContext: e.exec,
			t:                t,
		},
		tx:   &persistence.Transaction{},
		save: func() ([]byte, error) { return e.task.Save() },
	}

	e.exec.On("IsNonCancellable").Return(true).Maybe()
	e.factory.On("GetClient", e.ctx, "target").Return(e.client, nil).Maybe()
	e.task.request.ExpectedSourceCellId = "source"
	e.task.request.DstCellId = "target"
	e.task.state.BlockSize = 4096
	e.task.state.BlocksCount = 10
	t.Cleanup(func() { e.source.AssertExpectations(t) })
	return e
}

func (e *transferWorkerTest) expectLock(meta *resources.DiskMeta, err error) {
	e.storage.On(
		"LockDisk",
		e.ctx,
		e.worker.tx,
		resources.LockDiskParams{DiskID: "disk", TaskID: "task-id"},
	).Return(meta, err).Once()
}

func (e *transferWorkerTest) expectOwnerTagRemoval(
	link nbs.VolumeLink,
	configVersion uint32,
) {

	volume := nbs.VolumeInfo{
		Tags:          map[string]string{"volume-link-task-id": "task-id"},
		ConfigVersion: configVersion,
	}
	e.expectTargetRead(link).Return(volume, nil).Once()
	e.client.On(
		"RemoveVolumeTags",
		e.ctx,
		link.FollowerDiskID,
		configVersion,
		[]string{"volume-link-task-id=task-id"},
	).Return(nil).Once()
	e.expectTargetRead(link).Return(nbs.VolumeInfo{}, nil).Once()
}

func readyTransferDisk() *resources.DiskMeta {
	return &resources.DiskMeta{
		ID:           "disk",
		ZoneID:       "source",
		CreateTaskID: "create-task",
		CreatedAt:    time.Unix(1, 0),
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestRegisteredTransferWorkerCompletes(t *testing.T) {
	e := newTransferWorkerTest(t)
	link := e.task.volumeLink()
	request, err := proto.Marshal(e.task.request)
	require.NoError(t, err)

	// Obtain the runnable task through the same registry as the worker.
	registry := tasks.NewRegistry()
	e.scheduler.On(
		"ScheduleRegularTasks",
		e.ctx,
		"disks.ClearDeletedDisks",
		mock.Anything,
	).Once()
	err = RegisterForExecution(
		e.ctx,
		&disks_config.DisksConfig{},
		nil,
		nil,
		"",
		e.storage,
		nil,
		registry,
		e.scheduler,
		e.pools,
		e.factory,
		e.task.cellSelector,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		registry.TaskTypesForExecution(),
		TransferVolumeViaLinkTaskType,
	)
	task, err := registry.NewTask(TransferVolumeViaLinkTaskType)
	require.NoError(t, err)
	require.True(t, task.(tasks.TaskWithRetryPolicy).IgnoreRetryLimit())

	// Resolve the physical source and create the standalone cross-cell follower.
	e.expectLock(readyTransferDisk(), nil)
	e.factory.On("HasClient", "source").Return(true).Once()
	e.factory.On("HasClient", "target").Return(true).Once()
	e.factory.On("GetClient", e.ctx, "source").Return(e.source, nil)
	e.source.On("Describe", e.ctx, "disk").Return(nbs.DiskParams{
		DiskID:               "disk-copy",
		BlockSize:            4096,
		BlocksCount:          10,
		BaseDiskID:           "image-base",
		BaseDiskCheckpointID: "base-cp",
	}, nil).Once()
	e.expectCreateTarget(link, "source/disk-copy").Run(func(args mock.Arguments) {
		require.NoError(t, args.Get(1).(func() error)())
	}).Return(nil).Once()
	volume := ownedTransferTarget("source/disk-copy")
	e.expectTargetRead(link).Return(volume, nil).Once()

	// Inspect the saved intent at the time the link RPC reaches the client.
	var saved protos.TransferVolumeViaLinkTaskState
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		state, err := task.Save()
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(state, &saved))
	}).Return(nil)
	e.source.On("GetVolumeLinkInfo", e.ctx, link).
		Return(nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound}, nil).Once()
	e.source.On("CreateVolumeLink", e.ctx, link).Run(func(mock.Arguments) {
		require.True(t, saved.LinkCreationStarted)
		require.False(t, saved.LinkCreated)
		require.True(t, saved.TargetCreated)
		require.Equal(t, "disk-copy", saved.GetSrcDisk().GetDiskId())
	}).Return(nil).Once()
	e.source.On("GetVolumeLinkInfo", e.ctx, link).Return(nbs.VolumeLinkInfo{
		Status:   nbs.VolumeLinkStatusCompleted,
		LinkUUID: "uuid",
	}, nil).Once()

	// Complete the handover using the dependencies supplied at registration.
	e.expectOwnerTagRemoval(link, 7)
	e.expectBaseRelease("task-id_release_source_base_disk").
		Return("release", nil).Once()
	e.scheduler.On("WaitTask", e.ctx, e.worker, "release").Return(nil, nil).Once()
	e.expectIncrementalCleanup("task-id_delete_disk_from_incremental").
		Return("incremental", nil).Once()
	e.scheduler.On("WaitTask", e.ctx, e.worker, "incremental").
		Return(nil, nil).Once()
	e.expectSuccessCommit(t, nil)
	require.NoError(t, task.Load(request, nil))
	e.task = task.(*transferVolumeViaLinkTask)
	require.True(t, errors.IsNonCancellable(task.Cancel(e.ctx, e.worker)))
	require.NoError(t, task.Run(e.ctx, e.worker))
	var locked protos.TransferVolumeViaLinkTaskState
	require.NoError(t, proto.Unmarshal(e.worker.committed, &locked))
	require.True(t, locked.DiskLocked)

	// Metadata identifies the link and its physical endpoints after restart.
	state, err := task.Save()
	require.NoError(t, err)
	e.restart(t, state)
	require.NoError(t, e.task.Run(e.ctx, e.worker))
	metadata, err := e.task.GetMetadata(e.ctx)
	require.NoError(t, err)
	want := &disk_manager.TransferVolumeViaLinkMetadata{
		LogicalDiskId: "disk",
		LinkUuid:      "uuid",
		Status:        string(nbs.VolumeLinkStatusCompleted),
		SrcDisk:       &disk_manager.DiskId{ZoneId: "source", DiskId: "disk-copy"},
		DstDisk:       &disk_manager.DiskId{ZoneId: "target", DiskId: "disk"},
	}

	require.True(t, proto.Equal(want, metadata), "%v", metadata)
	require.IsType(t, &empty.Empty{}, e.task.GetResponse())
}

func TestTransferWorkerRejectsInvalidAdmission(t *testing.T) {
	for _, test := range []struct {
		name      string
		diskID    string
		creator   string
		cell      string
		wantError string
	}{
		{"missing-disk", "", "create-task", "source", "logical disk ID"},
		{"missing-creator", "disk", "", "source", "source disk identity"},
		{"missing-cell", "disk", "create-task", "", "source disk identity"},
		{"cancellable", "disk", "create-task", "source", "non-cancellable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			exec := tasks_mocks.NewExecutionContextMock()
			exec.On("IsNonCancellable").Return(false).Maybe()
			task := &transferVolumeViaLinkTask{
				request: &protos.TransferVolumeViaLinkRequest{
					LogicalDiskId:              test.diskID,
					ExpectedSourceCreateTaskId: test.creator,
					ExpectedSourceCellId:       test.cell,
				},
			}

			// Reject admission before touching disk metadata or NBS.
			err := task.Run(ctx, exec)
			require.True(t, errors.IsNonCancellable(err))
			require.ErrorContains(t, err, test.wantError)
		})
	}
}

func TestTransferWorkerFencesDiskIdentity(t *testing.T) {
	for _, name := range []string{
		"busy", "commit-failed", "recreated", "relocated", "resumed", "missing",
	} {
		t.Run(name, func(t *testing.T) {
			e := newTransferWorkerTest(t)
			wasLocked := name == "resumed"
			e.task.state.DiskLocked = wasLocked
			meta := readyTransferDisk()
			var lockErr error
			switch name {
			case "busy":
				lockErr = errors.NewInterruptExecutionError()
			case "commit-failed":
				e.worker.commitErr = fmt.Errorf("transaction aborted")
			case "recreated", "resumed":
				meta.CreateTaskID = "other-task"
			case "relocated":
				meta.ZoneID = "other-cell"
			case "missing":
				meta = nil
				lockErr = errors.NewNonRetriableErrorf("missing disk")
			}

			// A resumed transfer retains its recovery state if the disk changed.
			e.expectLock(meta, lockErr)
			if wasLocked {
				e.exec.On("SaveState", e.ctx).Return(nil).Once()
			}

			err := e.task.Run(e.ctx, e.worker)
			switch name {
			case "busy":
				require.ErrorIs(t, err, lockErr)
			case "commit-failed", "resumed":
				require.True(t, errors.CanRetry(err))
			default:
				require.True(t, errors.IsNonCancellable(err))
			}

			require.Nil(t, e.worker.committed)
			require.Equal(t, wasLocked, e.task.state.DiskLocked)
			require.Equal(t, wasLocked, e.task.state.RecoveryRequired)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
		})
	}
}

func TestTransferWorkerChecksTargetBeforeRetryingLink(t *testing.T) {
	for _, name := range []string{"foreign", "missing", "owned", "stale-worker"} {
		t.Run(name, func(t *testing.T) {
			e := newTransferWorkerTest(t)
			e.task.state.TargetCreated = true
			e.task.state.LinkCreationStarted = true
			link := e.task.volumeLink()
			e.expectLock(readyTransferDisk(), nil)
			e.factory.On("GetClient", e.ctx, "source").Return(e.source, nil).Once()
			e.source.On("GetVolumeLinkInfo", e.ctx, link).
				Return(nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound}, nil).Once()

			// NBS reports no link after a persisted create intent.
			volume := ownedTransferTarget("source/disk-copy")
			var readErr error
			switch name {
			case "missing":
				readErr = &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
			case "foreign":
				volume.Tags["volume-link-task-id"] = "other"
			}

			e.expectTargetRead(link).Return(volume, readErr).Once()

			// Only the matching follower and a current worker may retry Create.
			var checkpointErr error
			if name == "stale-worker" {
				checkpointErr = errors.NewWrongGenerationError()
			}

			e.exec.On("SaveState", e.ctx).Return(checkpointErr).Once()
			if name == "owned" {
				e.source.On("CreateVolumeLink", e.ctx, link).
					Return(errors.NewRetriableErrorf("reply lost")).Once()
			}

			err := e.task.Run(e.ctx, e.worker)
			if checkpointErr != nil {
				require.ErrorIs(t, err, checkpointErr)
			} else {
				require.True(t, errors.CanRetry(err))
			}

			require.True(t, e.task.state.LinkCreationStarted)
			require.True(t, e.task.state.DiskLocked)
			wantRecovery := name == "foreign" || name == "missing"
			require.Equal(t, wantRecovery, e.task.state.RecoveryRequired)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			e.client.AssertNumberOfCalls(t, "DeleteWithoutCopyFallback", 0)
		})
	}
}
