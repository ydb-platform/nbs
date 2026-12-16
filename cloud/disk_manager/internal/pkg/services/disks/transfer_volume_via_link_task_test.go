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
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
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
	e.task.state.Step = protos.TransferStep_PrepareTarget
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

func (e *transferWorkerTest) expectOverlayReservation(
	baseID string,
	checkpointID string,
) *mock.Call {

	return e.pools.On(
		"ReserveOverlayTransferTx",
		e.ctx,
		e.worker.tx,
		&types.Disk{ZoneId: "source", DiskId: "disk"},
		baseID,
		checkpointID,
		"target",
	)
}

func (e *transferWorkerTest) expectRebasedSource(baseID, checkpointID string) {
	e.factory.On("GetClient", e.ctx, "source").Return(e.source, nil).Once()
	volume := nbs.DiskParams{
		DiskID:               "disk-copy",
		BaseDiskID:           baseID,
		BaseDiskCheckpointID: checkpointID,
		BlockSize:            4096,
		BlocksCount:          10,
	}

	e.source.On("DescribeWithoutCopyFallback", e.ctx, "disk-copy").
		Return(volume, nil).Once()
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
		e.pools,
		registry,
		e.scheduler,
		nil,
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

	// Reserve a base for the same image in the destination cell.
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
	reservation := pool_storage.RebaseInfo{
		OverlayDisk:      &types.Disk{ZoneId: "source", DiskId: "disk"},
		BaseDiskID:       "image-base",
		TargetZoneID:     "target",
		TargetBaseDiskID: "target-base",
		SlotGeneration:   7,
	}

	e.expectOverlayReservation("image-base", "base-cp").
		Return(reservation, nil).Once()

	// Inspect the last checkpoint when each mutating RPC reaches NBS.
	var saved protos.TransferVolumeViaLinkTaskState
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		state, err := task.Save()
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(state, &saved))
	}).Return(nil)

	// The follower uses the reserved base, not the physical source base.
	create := e.expectCreateTarget(
		link,
		"source/disk-copy",
		"target-base",
		"base-cp",
	)
	create.Run(func(args mock.Arguments) {
		require.NoError(t, args.Get(1).(func() error)())
		e.exec.AssertNumberOfCalls(t, "SaveState", 1)
		require.Equal(t, protos.TransferStep_PrepareTarget, saved.Step)
		require.Equal(t, "target-base", saved.TargetBaseDiskId)
		require.EqualValues(t, 7, saved.SlotGeneration)
	}).Return(nil).Once()
	volume := ownedTransferTarget("source/disk-copy")
	volume.BaseDiskID = "target-base"
	volume.BaseDiskCheckpointID = "base-cp"
	e.expectTargetRead(link).Return(volume, nil).Once()

	e.source.On("GetVolumeLinkInfo", e.ctx, link).
		Return(nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound}, nil).Once()
	e.source.On("CreateVolumeLink", e.ctx, link).Run(func(mock.Arguments) {
		e.exec.AssertNumberOfCalls(t, "SaveState", 2)
		require.Equal(t, protos.TransferStep_CreateLink, saved.Step)
		require.Equal(t, "image-base", saved.SourceBaseDiskId)
		require.Equal(t, "base-cp", saved.SourceBaseDiskCheckpointId)
		require.Equal(t, "target-base", saved.TargetBaseDiskId)
		require.EqualValues(t, 7, saved.SlotGeneration)
		require.Equal(t, "disk-copy", saved.GetSrcDisk().GetDiskId())
	}).Return(nil).Once()
	e.source.On("GetVolumeLinkInfo", e.ctx, link).Return(nbs.VolumeLinkInfo{
		Status:   nbs.VolumeLinkStatusCompleted,
		LinkUUID: "uuid",
	}, nil).Once()

	// Complete the handover using the dependencies supplied at registration.
	e.expectOwnerTagRemoval(t, link, nil).Return(nil)
	e.expectTargetRead(link).Return(nbs.DiskParams{}, nil).Once()
	e.pools.On(
		"FinishOverlayTransferTx",
		e.ctx,
		mock.Anything,
		reservation,
		true, // commit
	).Return(nil).Once()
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
	require.Equal(t, protos.TransferStep_PrepareTarget, locked.Step)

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
			if !wasLocked {
				e.task.state.Step = protos.TransferStep_LockDisk
			}

			step := e.task.state.Step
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
			require.Equal(t, step, e.task.state.Step)
			require.Equal(t, wasLocked, e.task.state.RecoveryRequired)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
		})
	}
}

func TestTransferWorkerChecksTargetBeforeRetryingLink(t *testing.T) {
	for _, name := range []string{"foreign", "missing", "owned", "stale-worker"} {
		t.Run(name, func(t *testing.T) {
			e := newTransferWorkerTest(t)
			e.task.state.Step = protos.TransferStep_CreateLink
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

			require.Equal(t, protos.TransferStep_CreateLink, e.task.state.Step)

			// A mismatched or missing follower goes to recovery, never to Create.
			switch name {
			case "foreign":
				require.ErrorContains(
					t,
					err,
					`source-disk-id expected "source/disk-copy", got "source/disk-copy"`,
				)
				require.ErrorContains(
					t,
					err,
					`volume-link-task-id expected "task-id", got "other"`,
				)
			case "missing":
				require.ErrorContains(t, err, readErr.Error())
			}

			canRetryCreate := name == "owned" || name == "stale-worker"
			require.Equal(t, !canRetryCreate, e.task.state.RecoveryRequired)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			e.client.AssertNumberOfCalls(t, "DeleteWithoutCopyFallback", 0)
		})
	}
}

func TestTransferRejectsMissingOverlayBaseBeforeCreate(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.SourceBaseDiskId = "image-base"
	e.task.state.SourceBaseDiskCheckpointId = "base-cp"
	e.expectLock(readyTransferDisk(), nil)

	// A missing pool must not silently turn the overlay into a full copy.
	e.expectOverlayReservation("image-base", "base-cp").Return(
		pool_storage.RebaseInfo{},
		errors.NewNonRetriableErrorf("no pool"),
	).Once()
	e.exec.On("SaveState", e.ctx).Return(nil).Once()
	e.expectFailureCommit(t, nil)

	err := e.task.Run(e.ctx, e.worker)
	require.ErrorContains(t, err, "no pool")
	require.True(t, errors.IsNonCancellable(err))
	require.Equal(t, protos.TransferStep_Failed, e.task.state.Step)
	e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
}

func TestTransferResumesOverlayReservation(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.SourceBaseDiskId = "old-base"
	e.task.state.SourceBaseDiskCheckpointId = "image"
	info := pool_storage.RebaseInfo{
		OverlayDisk:      e.task.logicalSource(),
		BaseDiskID:       "base-a",
		TargetZoneID:     "target",
		TargetBaseDiskID: "base-b",
		SlotGeneration:   4,
	}

	// A cold pool must be allowed to provision an equivalent base first.
	e.expectOverlayReservation("old-base", "image").
		Return(pool_storage.RebaseInfo{}, nil).Once()
	err := e.task.prepare(e.ctx, e.worker, readyTransferDisk())
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	require.Empty(t, e.task.state.TargetBaseDiskId)

	// During the wait, pools moved the physical source to an equivalent base.
	e.expectOverlayReservation("old-base", "image").Return(
		pool_storage.RebaseInfo{},
		&pool_storage.OverlayBaseChangedError{BaseDiskID: "base-a"},
	).Once()
	e.expectRebasedSource("base-a", "image")
	var refreshed []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		var err error
		refreshed, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil).Once()
	err = e.task.prepare(e.ctx, e.worker, readyTransferDisk())
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	e.restart(t, refreshed)
	require.Equal(t, "base-a", e.task.state.SourceBaseDiskId)
	require.Empty(t, e.task.state.TargetBaseDiskId)

	// A restart after the reservation commit must reuse the same slot.
	e.expectOverlayReservation("base-a", "image").Return(info, nil).Twice()
	require.NoError(t, e.task.prepare(e.ctx, e.worker, readyTransferDisk()))
	e.restart(t, e.worker.committed)
	require.Empty(t, e.task.state.TargetBaseDiskId)

	require.NoError(t, e.task.prepare(e.ctx, e.worker, readyTransferDisk()))
	require.Equal(t, "base-b", e.task.state.TargetBaseDiskId)
	require.EqualValues(t, 4, e.task.state.SlotGeneration)

	// The persisted choice survives subsequent retries without reallocation.
	saved, err := e.task.Save()
	require.NoError(t, err)
	e.restart(t, saved)
	require.NoError(t, e.task.prepare(e.ctx, e.worker, readyTransferDisk()))
	e.pools.AssertNumberOfCalls(t, "ReserveOverlayTransferTx", 4)
}

func TestTransferRejectsRebaseToDifferentCheckpoint(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.SourceBaseDiskId = "old-base"
	e.task.state.SourceBaseDiskCheckpointId = "image"

	// The physical ID matches the new slot, but the inherited data changed.
	e.expectRebasedSource("new-base", "other-image")

	err := e.task.refreshOverlayBase(e.ctx, e.worker, "new-base")
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, "other-image")
	require.Equal(t, "old-base", e.task.state.SourceBaseDiskId)
}
