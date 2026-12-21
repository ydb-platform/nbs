package disks

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	pools_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type transferPreparation = func(context.Context, *persistence.Transaction) error

type transferFinishTest struct {
	*transferTargetTest
	storage       *storage_mocks.StorageMock
	scheduler     *tasks_mocks.SchedulerMock
	pools         *pools_mocks.ServiceMock
	inPreparation bool
}

func newTransferFinishTest(t *testing.T) *transferFinishTest {
	t.Helper()

	e := &transferFinishTest{
		transferTargetTest: newTransferTargetTest(t),
		storage:            storage_mocks.NewStorageMock(),
		scheduler:          tasks_mocks.NewSchedulerMock(),
		pools:              pools_mocks.NewServiceMock(),
	}

	e.task.storage = e.storage
	e.task.scheduler = e.scheduler
	e.task.poolService = e.pools
	e.task.request.LogicalDiskId = "disk"
	e.task.request.ExpectedSourceCreateTaskId = "create-task"
	e.task.state.SrcDisk = &types.Disk{ZoneId: "source", DiskId: "disk-copy"}
	e.task.state.DstDisk = &types.Disk{ZoneId: "target", DiskId: "disk"}
	e.task.state.DiskLocked = true
	e.exec.On("GetTaskID").Run(func(mock.Arguments) {
		require.False(t, e.inPreparation, "execution context mutex is held")
	}).Return("task-id").Maybe()
	t.Cleanup(func() {
		mock.AssertExpectationsForObjects(t, e.storage, e.scheduler, e.pools)
	})
	return e
}

func (e *transferFinishTest) checkPreparation(
	t *testing.T,
	prepare transferPreparation,
	tx *persistence.Transaction,
	wantErr error,
) {

	t.Helper()
	e.inPreparation = true
	defer func() { e.inPreparation = false }()
	require.Equal(t, wantErr, prepare(e.ctx, tx))
}

func (e *transferFinishTest) expectFailureCommit(t *testing.T, result error) {
	t.Helper()
	tx := &persistence.Transaction{}
	e.storage.On("UnlockDisk", e.ctx, tx, "disk", "task-id").Return(result).Once()
	e.exec.On(
		"FinishWithNonCancellableErrorAndPreparation",
		e.ctx,
		mock.Anything,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		require.True(t, e.task.state.LockReleased)
		require.ErrorContains(t, args.Error(1), "creation failed")
		e.checkPreparation(t, args.Get(2).(transferPreparation), tx, result)
	}).Return(result).Once()
}

func (e *transferFinishTest) expectOwnerTagRemoval(
	t *testing.T,
	link nbs.VolumeLink,
	wantSaveErr error,
) *mock.Call {

	t.Helper()
	volume := nbs.DiskParams{
		Tags: map[string]string{"volume-link-task-id": "task-id"},
	}
	e.expectTargetRead(link).Return(volume, nil).Once()

	return e.client.On(
		"ModifyTagsWithoutCopyFallback",
		e.ctx,
		mock.Anything,
		link.FollowerDiskID,
		[]string(nil),
		[]string{"volume-link-task-id=task-id"},
	).Run(func(args mock.Arguments) {
		saveState := args.Get(1).(func() error)
		require.ErrorIs(t, saveState(), wantSaveErr)
	}).Once()
}

func (e *transferFinishTest) expectSuccessCommit(t *testing.T, result error) {
	t.Helper()
	tx := &persistence.Transaction{}
	e.storage.On(
		"FinishDiskTransfer",
		e.ctx,
		tx,
		resources.FinishDiskTransferParams{
			DiskID:       "disk",
			SourceCellID: "source",
			TargetCellID: e.task.state.DstDisk.ZoneId,
			CreateTaskID: "create-task",
			TaskID:       "task-id",
		},
	).Return(result).Once()
	e.exec.On("FinishWithPreparation", e.ctx, mock.Anything).
		Run(func(args mock.Arguments) {
			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.DiskLocked)
			e.checkPreparation(t, args.Get(1).(transferPreparation), tx, result)
		}).Return(result).Once()
}

////////////////////////////////////////////////////////////////////////////////

func TestTransferRollbackDeletesOnlyItsOwnTarget(t *testing.T) {
	cases := []string{"owned", "missing", "other-owner", "other-source"}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			e := newTransferFinishTest(t)
			e.task.state.DstDisk.ZoneId = "source"
			e.task.state.TargetCreated = true
			e.task.state.FailurePending = true
			e.task.state.ErrorMessage = "creation failed"
			link := e.task.volumeLink()

			// Reverse same-cell rollback must never fall back to disk-copy.
			volume := ownedTransferTarget("disk-copy")
			var readErr error
			switch name {
			case "owned":
				e.exec.On("SaveState", e.ctx).Return(nil).Once()
				e.client.On("DeleteWithoutCopyFallback", e.ctx, "disk").Return(nil).Once()
			case "missing":
				readErr = &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
			case "other-owner":
				volume.Tags["volume-link-task-id"] = "other-task"
			case "other-source":
				volume.Tags["source-disk-id"] = "other-disk"
			}

			e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)
			e.expectTargetRead(link).Return(volume, readErr).Once()
			e.expectFailureCommit(t, nil)

			// Unlock and record the original failure in one transaction.
			err := e.task.cleanupAndFail(e.ctx, e.exec)
			require.True(t, errors.IsNonCancellable(err))
			require.ErrorContains(t, err, "creation failed")
			require.True(t, e.task.state.LockReleased)
			require.True(t, e.task.state.CleanupDone)
		})
	}
}

func TestTransferRollbackRetainsLockOnFailure(t *testing.T) {
	e := newTransferFinishTest(t)
	e.task.state.FailurePending = true
	e.task.state.ErrorMessage = "creation failed"
	link := e.task.volumeLink()
	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)
	e.exec.On("SaveState", e.ctx).Return(nil)
	e.expectTargetRead(link).
		Return(ownedTransferTarget("source/disk-copy"), nil).Once()
	e.client.On("DeleteWithoutCopyFallback", e.ctx, "disk").
		Return(errors.NewNonRetriableErrorf("target busy")).Once()

	// Retain the original reason while cleanup is recovering.
	err := e.task.cleanupAndFail(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.RecoveryRequired)
	require.True(t, e.task.state.DiskLocked)
	require.False(t, e.task.state.CleanupDone)
	require.Equal(t, "creation failed", e.task.state.ErrorMessage)

	// On retry the follower may already be gone.
	e.expectTargetRead(link).Return(
		nbs.DiskParams{},
		&nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND},
	).Once()
	e.expectFailureCommit(t, fmt.Errorf("transaction aborted"))
	err = e.task.cleanupAndFail(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.DiskLocked)
	require.False(t, e.task.state.LockReleased)

	// With the target already gone, retry just the terminal transaction.
	e.expectFailureCommit(t, nil)
	err = e.task.cleanupAndFail(e.ctx, e.exec)
	require.True(t, errors.IsNonCancellable(err))
	require.ErrorContains(t, err, "creation failed")
	require.True(t, e.task.state.LockReleased)
}

func TestTransferRejectsUnsafeCleanup(t *testing.T) {
	e := newTransferFinishTest(t)
	e.task.state.LinkCreationStarted = true
	e.task.state.FailurePending = true
	e.task.state.ErrorMessage = "creation failed"
	e.exec.On("SaveState", e.ctx).Return(nil).Once()

	// A lost response to link creation can already have promoted the target.
	err := e.task.cleanupAndFail(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.RecoveryRequired)
	require.True(t, e.task.state.DiskLocked)

	// Successful finalization also needs confirmation of handover.
	err = e.task.finish(e.ctx, e.exec)
	require.ErrorContains(t, err, "link status")
	require.False(t, e.task.state.TargetFinalized)
}

func TestTransferResumesAfterLostTagRemovalReply(t *testing.T) {
	e := newTransferFinishTest(t)
	link := e.task.volumeLink()
	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)

	// Persist the intent before NBS removes the task tag and loses the reply.
	var saved []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		require.True(t, e.task.state.TagRemovalStarted)
		var err error
		saved, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil).Once()
	lost := errors.NewRetriableErrorf("lost tag removal reply")
	e.expectOwnerTagRemoval(t, link, nil).Return(lost)
	require.ErrorIs(t, e.task.finalizeTarget(e.ctx, e.exec, link), lost)

	// No second tag removal is needed if the reply was lost.
	e.restart(t, saved)
	untagged := nbs.DiskParams{Tags: map[string]string{"keep": "value"}}
	e.expectTargetRead(link).Return(untagged, nil).Once()
	require.NoError(t, e.task.finalizeTarget(e.ctx, e.exec, link))
}

func TestTransferTagRemovalRequiresDurableIntent(t *testing.T) {
	e := newTransferFinishTest(t)
	link := e.task.volumeLink()
	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)
	stale := errors.NewWrongGenerationError()
	e.exec.On("SaveState", e.ctx).Return(stale).Once()
	e.expectOwnerTagRemoval(t, link, stale).Return(stale)

	// The client must stop before modifying tags if it cannot save the intent.
	require.ErrorIs(t, e.task.finalizeTarget(e.ctx, e.exec, link), stale)
	require.False(t, e.task.state.TagRemovalStarted)

	// An unrelated untagged volume cannot now be accepted as our target.
	e.expectTargetRead(link).Return(nbs.DiskParams{}, nil).Once()
	err := e.task.finalizeTarget(e.ctx, e.exec, link)
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
}

func TestTransferRechecksOwnershipAfterTagRemoval(t *testing.T) {
	for _, name := range []string{"retriable-error", "noop-success"} {
		t.Run(name, func(t *testing.T) {
			e := newTransferFinishTest(t)
			link := e.task.volumeLink()
			e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)
			e.exec.On("SaveState", e.ctx).Return(nil).Once()

			// A concurrent update can replace the tag just before the NBS action.
			var actionErr error
			if name == "retriable-error" {
				actionErr = errors.NewRetriableErrorf("tag removal failed")
			}

			e.expectOwnerTagRemoval(t, link, nil).Return(actionErr)
			foreign := nbs.DiskParams{Tags: map[string]string{
				"volume-link-task-id": "different-owner",
			}}
			e.expectTargetRead(link).Return(foreign, nil).Once()
			err := e.task.finalizeTarget(e.ctx, e.exec, link)
			if actionErr != nil {
				require.ErrorIs(t, err, actionErr)
				err = e.task.finalizeTarget(e.ctx, e.exec, link)
			}

			// Neither a failed request nor a no-op can finalize a foreign target.
			require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
			require.False(t, e.task.state.TargetFinalized)
		})
	}
}

func TestTransferWaitsForNBSToRemoveSourceTag(t *testing.T) {
	e := newTransferFinishTest(t)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	link := e.task.volumeLink()
	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)

	// While the source tag is visible, keep both tags and the disk lock.
	e.expectTargetRead(link).
		Return(ownedTransferTarget("source/disk-copy"), nil).Once()
	err := e.task.finish(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.False(t, e.task.state.RecoveryRequired)
	require.False(t, e.task.state.TagRemovalStarted)
	require.True(t, e.task.state.DiskLocked)

	// Once NBS clears the source tag, remove only this task's tag.
	e.exec.On("SaveState", e.ctx).Return(nil).Once()
	e.expectOwnerTagRemoval(t, link, nil).Return(nil)
	e.expectTargetRead(link).Return(nbs.DiskParams{}, nil).Once()
	require.NoError(t, e.task.finalizeTarget(e.ctx, e.exec, link))
}
