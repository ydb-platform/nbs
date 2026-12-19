package disks

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type volumeLinkRPCClient struct {
	nbs_client.ClientIface
	create func() error
}

func (c *volumeLinkRPCClient) CreateVolumeLink(
	context.Context,
	*nbs_protos.TCreateVolumeLinkRequest,
) (*nbs_protos.TCreateVolumeLinkResponse, error) {

	return nil, c.create()
}

type sdkVolumeLinkSource struct {
	nbs.Client
	sdk *nbs_client.Client
}

func (c *sdkVolumeLinkSource) CreateVolumeLink(
	ctx context.Context,
	link nbs.VolumeLink,
) error {

	return c.sdk.CreateVolumeLink(
		ctx,
		link.LeaderDiskID,
		link.FollowerDiskID,
		link.FollowerCellID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func TestTransferWorkerRetainsTargetAfterSDKCreateError(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.TargetCreated = true
	link := e.task.volumeLink()
	var checkpoint []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		var err error
		checkpoint, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil)

	// A single SDK call can time out after acceptance and reject the repeat.
	calls := 0
	impl := &volumeLinkRPCClient{create: func() error {
		require.True(t, e.task.state.LinkCreationStarted)
		calls++
		if calls == 1 {
			return &nbs_client.ClientError{Code: nbs_client.E_TIMEOUT}
		}

		return &nbs_client.ClientError{Code: nbs_client.E_ARGUMENT}
	}}
	timeout := time.Second
	delay := time.Duration(0)
	sdk := &nbs_client.Client{}
	sdk.Impl = nbs_client.NewDurableClient(
		impl,
		&nbs_client.DurableClientOpts{Timeout: &timeout, TimeoutIncrement: &delay},
		nbs_client.NewStderrLog(nbs_client.LOG_ERROR),
	)
	source := &sdkVolumeLinkSource{Client: e.source, sdk: sdk}
	e.factory.On("GetClient", e.ctx, "source").Return(source, nil)
	e.expectLock(readyTransferDisk(), nil)
	e.expectTargetRead(link).
		Return(ownedTransferTarget("source/disk-copy"), nil).Once()
	e.source.On("GetVolumeLinkInfo", e.ctx, link).
		Return(nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound}, nil).Once()
	err := e.task.Run(e.ctx, e.worker)
	require.True(t, errors.CanRetry(err))
	require.Equal(t, 2, calls)
	require.True(t, e.task.state.RecoveryRequired)
	require.True(t, e.task.state.DiskLocked)
	require.False(t, e.task.state.FailurePending)
	require.False(t, e.task.state.LinkCreated)
	metadata, err := e.task.GetMetadata(e.ctx)
	require.NoError(t, err)
	status := metadata.(*disk_manager.TransferVolumeViaLinkMetadata)
	require.True(t, status.RecoveryRequired)
	require.NotEmpty(t, status.ErrorMessage)

	// Resume from the result of the first RPC after a lost reply.
	e.restart(t, checkpoint)
	e.expectLock(readyTransferDisk(), nil)
	e.source.On("GetVolumeLinkInfo", e.ctx, link).Return(nbs.VolumeLinkInfo{
		Status:   nbs.VolumeLinkStatusCompleted,
		LinkUUID: "uuid",
	}, nil).Once()
	e.expectOwnerTagRemoval(t, link, nil).Return(nil)
	e.expectTargetRead(link).Return(nbs.DiskParams{}, nil).Once()
	e.expectIncrementalCleanup("task-id_delete_disk_from_incremental").
		Return("incremental", nil).Once()
	e.scheduler.On("WaitTask", e.ctx, e.worker, "incremental").
		Return(nil, nil).Once()
	e.expectSuccessCommit(t, nil)
	require.NoError(t, e.task.Run(e.ctx, e.worker))
	require.False(t, e.task.state.RecoveryRequired)
	require.True(t, e.task.state.LockReleased)
	require.Equal(t, 2, calls)
}

func TestTransferWorkerRollsBackBeforeFirstLinkRPC(t *testing.T) {
	e := newTransferWorkerTest(t)
	e.task.state.TargetCreated = true
	link := e.task.volumeLink()
	e.factory.On("GetClient", e.ctx, "source").Return(e.source, nil)
	e.expectLock(readyTransferDisk(), nil)

	// The first intent write fails. The runner may serialize the state again.
	volume := ownedTransferTarget("source/disk-copy")
	e.expectTargetRead(link).Return(volume, nil).Once()
	e.source.On("GetVolumeLinkInfo", e.ctx, link).
		Return(nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound}, nil).Once()
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		require.True(t, e.task.state.LinkCreationStarted)
	}).Return(fmt.Errorf("intent write failed")).Once()
	err := e.task.Run(e.ctx, e.worker)
	require.True(t, errors.CanRetry(err))
	require.False(t, e.task.state.LinkCreationStarted)
	checkpoint, err := e.task.Save()
	require.NoError(t, err)

	// A subsequent permanent failure still allows rollback of our own target.
	e.restart(t, checkpoint)
	e.expectLock(readyTransferDisk(), nil)
	e.expectTargetRead(link).Return(volume, nil).Once()
	e.exec.On("SaveState", e.ctx).Return(nil)
	failure := errors.NewNonRetriableErrorf("creation failed")
	e.source.On("GetVolumeLinkInfo", e.ctx, link).
		Return(nbs.VolumeLinkInfo{}, failure).Once()
	e.client.On("DeleteWithoutCopyFallback", e.ctx, link.FollowerDiskID).
		Return(nil).Once()
	e.expectFailureCommit(t, nil)
	err = e.task.Run(e.ctx, e.worker)
	require.True(t, errors.IsNonCancellable(err))
	require.ErrorContains(t, err, "creation failed")
	require.True(t, e.task.state.LockReleased)
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
}

func TestTransferWorkerRejectsUnexpectedLink(t *testing.T) {
	for _, test := range []struct {
		name      string
		intent    bool
		savedUUID string
		replyUUID string
		status    nbs.VolumeLinkStatus
	}{
		{"foreign-completion", false, "", "foreign", nbs.VolumeLinkStatusCompleted},
		{"changed-uuid", true, "expected", "other", nbs.VolumeLinkStatusPreparing},
		{"missing-uuid", true, "expected", "", nbs.VolumeLinkStatusCompleted},
		{"disappeared", true, "expected", "", nbs.VolumeLinkStatusNotFound},
		{"failed", true, "expected", "expected", nbs.VolumeLinkStatusError},
		{"unknown-status", true, "expected", "expected", "UNKNOWN"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferWorkerTest(t)
			e.task.state.TargetCreated = test.intent
			e.task.state.LinkCreationStarted = test.intent
			e.task.state.LinkCreated = test.savedUUID != ""
			e.task.state.LinkUUID = test.savedUUID
			link := e.task.volumeLink()
			runs := 1
			if test.status == nbs.VolumeLinkStatusError {
				runs = 2
			}

			e.exec.On("SaveState", e.ctx).Return(nil)
			e.factory.On("GetClient", e.ctx, "source").Return(e.source, nil).Times(runs)

			// Refuse to adopt a different link or roll back an ambiguous handover.
			info := nbs.VolumeLinkInfo{
				Status:       test.status,
				LinkUUID:     test.replyUUID,
				ErrorMessage: "NBS error",
			}

			e.source.On("GetVolumeLinkInfo", e.ctx, link).Return(info, nil).Times(runs)
			for i := 0; i < runs; i++ {
				e.expectLock(readyTransferDisk(), nil)
				require.True(t, errors.CanRetry(e.task.Run(e.ctx, e.worker)))
			}

			if test.status == nbs.VolumeLinkStatusError {
				require.Equal(t, info.ErrorMessage, e.task.state.ErrorMessage)
				e.exec.AssertNumberOfCalls(t, "SaveState", 1)
			}

			require.True(t, e.task.state.RecoveryRequired)
			require.False(t, e.task.state.FailurePending)
			require.Equal(t, test.savedUUID, e.task.state.LinkUUID)
			require.False(t, e.task.state.LockReleased)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
			e.client.AssertNumberOfCalls(t, "DeleteWithoutCopyFallback", 0)
		})
	}
}

func TestTransferWorkerStopsPollingAndReportsLinkStatus(t *testing.T) {
	e := newTransferWorkerTest(t)
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	e.ctx = ctx
	link := e.task.volumeLink()
	e.task.state.LinkCreationStarted = true
	e.task.state.LinkCreated = true
	e.task.state.LinkUUID = "uuid"
	info := nbs.VolumeLinkInfo{
		Status:   nbs.VolumeLinkStatusLeadershipTransferred,
		LinkUUID: "uuid",
	}

	e.expectLock(readyTransferDisk(), nil)
	e.factory.On("GetClient", ctx, "source").Return(e.source, nil).Once()

	// Stop the worker as soon as it has persisted an intermediate NBS status.
	e.source.On("GetVolumeLinkInfo", ctx, link).Return(info, nil).Once()
	e.exec.On("SaveState", ctx).
		Run(func(mock.Arguments) { cancel() }).Return(nil).Once()
	require.ErrorIs(t, e.task.Run(ctx, e.worker), context.Canceled)
	metadata, err := e.task.GetMetadata(ctx)
	require.NoError(t, err)
	status := metadata.(*disk_manager.TransferVolumeViaLinkMetadata).GetStatus()
	require.Equal(t, string(info.Status), status)
	require.True(t, e.task.state.DiskLocked)

	// Polling the same UUID and status requires no additional checkpoint.
	err = e.task.updateLinkStatus(context.Background(), e.worker, info)
	require.NoError(t, err)
	e.exec.AssertNumberOfCalls(t, "SaveState", 1)
}

func TestTransferWorkerResumesTerminalSteps(t *testing.T) {
	for _, path := range []string{"completed", "rollback"} {
		t.Run(path, func(t *testing.T) {
			e := newTransferWorkerTest(t)
			e.task.state.CleanupDone = true
			if path == "completed" {
				e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
				e.task.state.LinkCreated = true
				e.task.state.LinkCreationStarted = true
				e.task.state.TargetFinalized = true
				e.expectLock(readyTransferDisk(), nil)
				e.expectSuccessCommit(t, nil)
			} else {
				e.task.state.FailurePending = true
				e.task.state.ErrorMessage = "creation failed"
				e.expectFailureCommit(t, nil)
			}

			// A fresh worker only needs the outstanding terminal transaction.
			state, err := e.task.Save()
			require.NoError(t, err)
			e.restart(t, state)
			err = e.task.Run(e.ctx, e.worker)
			if path == "completed" {
				require.NoError(t, err)
			} else {
				require.True(t, errors.IsNonCancellable(err))
				require.ErrorContains(t, err, "creation failed")
			}

			require.True(t, e.task.state.LockReleased)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
		})
	}
}
