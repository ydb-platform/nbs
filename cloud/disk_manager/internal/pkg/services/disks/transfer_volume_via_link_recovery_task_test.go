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
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

func (c *preparationLockedExecutionContext) FinishWithNonCancellableErrorAndPreparation(
	ctx context.Context,
	err error,
	prepare func(context.Context, *persistence.Transaction) error,
) error {

	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.ExecutionContext.FinishWithNonCancellableErrorAndPreparation(
		ctx,
		err,
		prepare,
	)
}

type volumeLinkRPCClient struct {
	nbs_client.ClientIface
	create func(
		context.Context,
		*nbs_protos.TCreateVolumeLinkRequest,
	) (*nbs_protos.TCreateVolumeLinkResponse, error)
}

func (c *volumeLinkRPCClient) CreateVolumeLink(
	ctx context.Context,
	request *nbs_protos.TCreateVolumeLinkRequest,
) (
	*nbs_protos.TCreateVolumeLinkResponse,
	error,
) {

	return c.create(ctx, request)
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

func TestTransferVolumeViaLinkRetainsTargetAfterAmbiguousCreate(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.TargetCreated = true
	e.expectOwnedTarget()
	var persisted []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		var err error
		persisted, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil)
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
		nil,
	).Once()
	e.source.On("CreateVolumeLink", e.ctx, e.link).Run(func(mock.Arguments) {
		require.True(t, e.task.state.LinkCreationStarted)
		require.NotEmpty(t, persisted)
	}).Return(errors.NewRetriableErrorf("lost reply")).Once()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)

	// The next worker observes the link created by the lost request.
	e.restartTask(persisted)
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusCompleted, LinkUUID: "uuid"},
		nil,
	).Once()
	e.expectFinish(e.exec, nil)
	e.expectLock()
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	e.assertExpectations()
}

func TestTransferVolumeViaLinkDoesNotCleanUpAfterEarlierUnknownCreate(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.TargetCreated = true
	e.task.state.LinkCreationStarted = true
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
		nil,
	).Once()
	e.source.On(
		"CreateVolumeLink",
		e.ctx,
		e.link,
	).Return(&nbs_client.ClientError{Code: nbs_client.E_ARGUMENT}).Once()
	e.expectLock()

	// An explicit rejection of a retry does not undo the first RPC.
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.True(t, e.task.state.LinkCreationStarted)
	require.True(t, e.task.state.RecoveryRequired)
	require.False(t, e.task.state.LockReleased)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkResumesRecoveryAndReleasesLock(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.TargetCreated = true
	e.task.state.LinkCreationStarted = true
	e.task.state.LinkCreated = true
	e.task.state.LinkUUID = "uuid"
	var saved []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		var err error
		saved, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil)
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{
			Status:       nbs.VolumeLinkStatusError,
			LinkUUID:     "uuid",
			ErrorMessage: "copy failed",
		},
		nil,
	).Once()
	e.expectLock()
	err := e.task.Run(e.ctx, e.exec)
	require.ErrorIs(t, err, errors.NewEmptyRetriableError())
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.RecoveryRequired)
	require.False(t, e.task.state.LockReleased)
	require.Equal(t, string(nbs.VolumeLinkStatusError), e.task.state.Status)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.storage.AssertNumberOfCalls(t, "FinishDiskTransfer", 0)

	// An executable owner can recover when NBS reports completion.
	e.restartTask(saved)
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{
			Status:   nbs.VolumeLinkStatusCompleted,
			LinkUUID: "uuid",
		},
		nil,
	).Once()
	e.expectLock()
	e.expectFinish(e.exec, nil)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	require.True(t, e.task.state.LockReleased)
	require.False(t, e.task.state.RecoveryRequired)
	require.Empty(t, e.task.state.ErrorMessage)
	finished, err := e.task.Save()
	require.NoError(t, err)
	e.restartTask(finished)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRetriesFailedIncrementalCleanup(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.TargetFinalized = true
	e.task.state.IncrementalCleanupTaskId = "failed-cleanup-id"
	var saved []byte
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		require.Empty(t, e.task.state.IncrementalCleanupTaskId)
		require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
		var err error
		saved, err = e.task.Save()
		require.NoError(t, err)
	}).Return(nil).Once()
	e.scheduler.On(
		"WaitTask",
		e.ctx,
		e.exec,
		"failed-cleanup-id",
	).Return(nil, errors.NewNonRetriableErrorf("cleanup failed")).Once()
	e.scheduler.On("GetOperation", e.ctx, "failed-cleanup-id").Return(
		&operation.Operation{
			Done: true,
			Result: &operation.Operation_Error{Error: grpc_status.New(
				grpc_codes.Internal,
				"cleanup failed",
			).Proto()},
		},
		nil,
	).Once()
	e.scheduler.On(
		"WaitTaskEnded",
		e.ctx,
		"failed-cleanup-id",
	).Run(func(mock.Arguments) {

		require.Equal(t, "failed-cleanup-id", e.task.state.IncrementalCleanupTaskId)
		require.Zero(t, e.task.state.IncrementalCleanupAttempt)
	}).Return(nil).Once()
	e.expectLock()
	err := e.task.Run(e.ctx, e.exec)
	require.ErrorIs(t, err, errors.NewEmptyRetriableError())
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.RecoveryRequired)
	require.False(t, e.task.state.LockReleased)
	e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)

	// Schedule a new child only after the failed attempt has ended.
	e.restartTask(saved)
	e.allowSaves()
	e.expectLock()
	e.expectFinish(e.exec, nil)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	require.Equal(t, "cleanup-id", e.task.state.IncrementalCleanupTaskId)
	require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
	require.True(t, e.task.state.LockReleased)
	require.False(t, e.task.state.RecoveryRequired)
	require.Empty(t, e.task.state.ErrorMessage)
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkKeepsCleanupAttemptOnWaitErrors(t *testing.T) {
	for _, test := range []struct {
		name      string
		child     *operation.Operation
		lookupErr error
		endErr    error
	}{
		{name: "status-unavailable", lookupErr: fmt.Errorf("database unavailable")},
		{name: "running", child: &operation.Operation{}},
		{
			name: "cancelling",
			child: &operation.Operation{
				Done: true,
				Result: &operation.Operation_Error{
					Error: grpc_status.New(grpc_codes.Canceled, "cancelling").Proto(),
				},
			},
			endErr: errors.NewInterruptExecutionError(),
		},
		{name: "already-succeeded", child: &operation.Operation{Done: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.task.state.TargetFinalized = true
			e.task.state.IncrementalCleanupTaskId = "cleanup-id"
			e.scheduler.On(
				"WaitTask",
				e.ctx,
				e.exec,
				"cleanup-id",
			).Return(nil, fmt.Errorf("waiting failed")).Once()
			e.scheduler.On(
				"GetOperation",
				e.ctx,
				"cleanup-id",
			).Return(test.child, test.lookupErr).Once()
			if test.endErr != nil {
				e.scheduler.On(
					"WaitTaskEnded",
					e.ctx,
					"cleanup-id",
				).Return(test.endErr).Once()
			}

			// Keep the child ID while its outcome or cancellation is unresolved.
			e.expectLock()
			err := e.task.Run(e.ctx, e.exec)
			if test.endErr != nil {
				require.ErrorIs(t, err, test.endErr)
			} else {
				require.ErrorIs(t, err, errors.NewEmptyRetriableError())
			}

			require.True(t, errors.CanRetry(err))
			require.Equal(t, "cleanup-id", e.task.state.IncrementalCleanupTaskId)
			require.Zero(t, e.task.state.IncrementalCleanupAttempt)
			require.False(t, e.task.state.LockReleased)
			if test.endErr != nil {
				e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)
				e.exec.AssertNumberOfCalls(t, "FinishWithPreparation", 0)
				e.assertExpectations()
				return
			}

			e.expectLock()
			e.expectFinish(e.exec, nil)
			require.NoError(t, e.task.Run(e.ctx, e.exec))
			require.True(t, e.task.state.LockReleased)
			e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkReusesCleanupKeyAfterLostScheduleReply(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.TargetFinalized = true
	e.task.state.IncrementalCleanupAttempt = 1
	e.scheduler.On(
		"ScheduleTask",
		mock.MatchedBy(func(ctx context.Context) bool {
			return headers.GetIdempotencyKey(ctx) == "task-id_delete_disk_from_incremental_1"
		}),
		"dataplane.DeleteDiskFromIncremental",
		"",
		&dataplane_protos.DeleteDiskFromIncrementalRequest{
			Disk: &types.Disk{ZoneId: "source-cell", DiskId: "leader"},
		},
	).Return("", fmt.Errorf("reply lost after scheduling")).Once()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.Empty(t, e.task.state.IncrementalCleanupTaskId)
	require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
	saved, err := e.task.Save()
	require.NoError(t, err)

	// The repeated schedule must use the same idempotency key.
	e.restartTask(saved)
	e.expectLock()
	e.expectFinish(e.exec, nil)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 2)
	require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
	require.True(t, e.task.state.LockReleased)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkSavesCleanupAttemptBeforeScheduling(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.TargetFinalized = true
	e.task.state.IncrementalCleanupTaskId = "failed-cleanup-id"
	durable, err := e.task.Save()
	require.NoError(t, err)
	e.exec.On(
		"SaveState",
		e.ctx,
	).Return(fmt.Errorf("checkpoint unavailable")).Once()
	child := &operation.Operation{
		Done: true,
		Result: &operation.Operation_Error{
			Error: grpc_status.New(grpc_codes.Internal, "cleanup failed").Proto(),
		},
	}

	e.scheduler.On(
		"WaitTask",
		e.ctx,
		e.exec,
		"failed-cleanup-id",
	).Return(nil, fmt.Errorf("cleanup failed")).Twice()
	e.scheduler.On(
		"GetOperation",
		e.ctx,
		"failed-cleanup-id",
	).Return(child, nil).Twice()
	e.scheduler.On("WaitTaskEnded", e.ctx, "failed-cleanup-id").Return(nil).Twice()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)

	// Reload the last durable state after the failed checkpoint.
	e.restartTask(durable)
	e.allowSaves()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
	e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)
	e.expectLock()
	e.expectFinish(e.exec, nil)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	require.Equal(t, uint64(1), e.task.state.IncrementalCleanupAttempt)
	require.True(t, e.task.state.LockReleased)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkKeepsCleanupAttemptOnExecutionInterruption(
	t *testing.T,
) {

	for _, test := range []struct {
		name          string
		failure       error
		cancelContext bool
	}{
		{"interrupted", errors.NewInterruptExecutionError(), false},
		{"wrong-generation", errors.NewWrongGenerationError(), false},
		{"context-cancelled", context.Canceled, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			ctx, cancel := context.WithCancel(e.ctx)
			defer cancel()
			e.ctx = ctx
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.task.state.TargetFinalized = true
			e.task.state.IncrementalCleanupTaskId = "cleanup-id"
			e.scheduler.On(
				"WaitTask",
				ctx,
				e.exec,
				"cleanup-id",
			).Run(func(mock.Arguments) {

				if test.cancelContext {
					cancel()
				}
			}).Return(nil, test.failure).Once()

			// Worker interruption must not advance the cleanup attempt.
			e.expectLock()
			require.ErrorIs(t, e.task.Run(ctx, e.exec), test.failure)
			require.Equal(t, "cleanup-id", e.task.state.IncrementalCleanupTaskId)
			require.Zero(t, e.task.state.IncrementalCleanupAttempt)
			e.scheduler.AssertNumberOfCalls(t, "GetOperation", 0)
			e.scheduler.AssertNumberOfCalls(t, "ScheduleTask", 0)
			e.exec.AssertNumberOfCalls(t, "FinishWithPreparation", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkCleansUpAfterIntentSaveFailureAndReload(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.TargetCreated = true
	e.expectOwnedTarget()
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
		nil,
	).Once()
	e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
		require.True(t, e.task.state.LinkCreationStarted)
	}).Return(fmt.Errorf("intent persistence failed")).Once()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.False(t, e.task.state.LinkCreationStarted)
	require.False(t, e.task.state.LinkCreated)
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
	// incrementRetriableErrorCount serializes the current task through Save.
	accounted, err := e.task.Save()
	require.NoError(t, err)
	e.restartTask(accounted)
	e.expectOwnedTarget()
	require.False(t, e.task.state.LinkCreationStarted)
	e.allowSaves()
	e.expectLock()
	// No create RPC has been sent, so a permanent status error still permits cleanup.
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{},
		&nbs_client.ClientError{Code: nbs_client.E_NOT_IMPLEMENTED},
	).Once()
	e.expectOwnedTarget()
	e.target.On(
		"DeletePhysicalVolume",
		e.ctx,
		e.link.FollowerDiskID,
	).Return(nil).Once()
	e.expectFailureRelease()
	require.ErrorIs(
		t,
		e.task.Run(e.ctx, e.exec),
		errors.NewEmptyNonCancellableError(),
	)
	require.False(t, e.task.state.LinkCreationStarted)
	require.False(t, e.task.state.TargetCreated)
	require.False(t, e.task.state.DiskLocked)
	require.True(t, e.task.state.LockReleased)
	require.False(t, e.task.state.RecoveryRequired)
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkReleasesLockWithoutReenteringExecutionContext(
	t *testing.T,
) {

	for _, name := range []string{"finish", "cleanup"} {
		t.Run(name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			locked := &preparationLockedExecutionContext{
				ExecutionContext: e.exec,
				t:                t,
			}

			if name == "finish" {
				e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
				e.task.state.TargetFinalized = true
				e.task.state.IncrementalCleanupTaskId = "cleanup-id"
				e.expectFinish(locked, nil)
				require.NoError(t, e.task.finish(e.ctx, locked))
			} else {
				e.allowSaves()
				e.task.state.FailurePending = true
				e.task.state.ErrorMessage = "creation rejected"
				e.expectOwnedTarget()
				e.target.On(
					"DeletePhysicalVolume",
					e.ctx,
					e.link.FollowerDiskID,
				).Return(nil).Once()
				e.expectFailureRelease()
				require.ErrorIs(
					t,
					e.task.cleanupAndFail(e.ctx, locked),
					errors.NewEmptyNonCancellableError(),
				)
			}

			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.DiskLocked)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkRetainsTargetAfterSDKCreateErrors(t *testing.T) {
	for _, test := range []struct {
		name      string
		code      uint32
		wantCalls int
	}{
		{"unsupported", nbs_client.E_NOT_IMPLEMENTED, 1},
		{"timeout-then-busy", nbs_client.E_TRY_AGAIN, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.allowSaves()
			e.task.state.TargetCreated = true
			rpcCalls := 0
			impl := &volumeLinkRPCClient{create: func(
				_ context.Context,
				request *nbs_protos.TCreateVolumeLinkRequest,
			) (
				*nbs_protos.TCreateVolumeLinkResponse,
				error,
			) {

				require.Equal(t, e.link.LeaderDiskID, request.LeaderDiskId)
				require.Equal(t, e.link.FollowerDiskID, request.FollowerDiskId)
				require.Equal(t, e.link.FollowerCellID, request.FollowerCellId)
				require.True(t, request.GetHeaders().GetExactDiskIdMatch())
				require.True(t, e.task.state.LinkCreationStarted)
				rpcCalls++
				if rpcCalls < test.wantCalls {
					// The first RPC may have taken effect before its reply was lost.
					return nil, &nbs_client.ClientError{Code: nbs_client.E_TIMEOUT}
				}

				return nil, &nbs_client.ClientError{Code: test.code}
			}}

			// Exercise the retry inside one SDK call.
			timeout := time.Second
			delay := time.Duration(0)
			sdk := &nbs_client.Client{}
			sdk.Impl = nbs_client.NewDurableClient(
				impl,
				&nbs_client.DurableClientOpts{
					Timeout:          &timeout,
					TimeoutIncrement: &delay,
				},
				nbs_client.NewStderrLog(nbs_client.LOG_ERROR),
			)
			e.factory = nbs_mocks.NewFactoryMock()
			e.task.nbsFactory = e.factory
			e.expectOwnedTarget()
			e.factory.On("GetClient", e.ctx, "source-cell").Return(
				&sdkVolumeLinkSource{Client: e.source, sdk: sdk},
				nil,
			).Once()
			e.expectLinkInfo().Return(
				nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
				nil,
			).Once()
			e.expectLock()
			err := e.task.Run(e.ctx, e.exec)
			require.ErrorIs(t, err, errors.NewEmptyRetriableError())
			require.True(t, errors.CanRetry(err))
			require.Equal(t, test.wantCalls, rpcCalls)
			require.True(t, e.task.state.LinkCreationStarted)
			require.True(t, e.task.state.TargetCreated)
			require.True(t, e.task.state.RecoveryRequired)
			require.True(t, e.task.state.DiskLocked)
			require.False(t, e.task.state.LockReleased)
			e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
			e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferRetriesFailedAtomicRelease(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.FailurePending = true
	e.task.state.ErrorMessage = "original transfer failure"
	e.expectTargetRead(e.link).Return(nbs.PhysicalVolume{}, nil).Once()
	e.exec.On(
		"FinishWithNonCancellableErrorAndPreparation",
		e.ctx,
		mock.Anything,
		mock.Anything,
	).Return(fmt.Errorf("transaction aborted")).Once()

	// The failed transaction must leave the task marked as lock owner.
	err := e.task.Run(e.ctx, e.exec)
	require.True(t, errors.CanRetry(err))
	require.True(t, e.task.state.DiskLocked)
	require.False(t, e.task.state.LockReleased)
	require.True(t, e.task.IgnoreRetryLimit())

	// The next execution retries the terminal transaction with the same error.
	e.expectFailureRelease()
	err = e.task.Run(e.ctx, e.exec)
	require.ErrorContains(t, err, "original transfer failure")
	require.True(t, e.task.state.LockReleased)
	e.assertExpectations()
}
