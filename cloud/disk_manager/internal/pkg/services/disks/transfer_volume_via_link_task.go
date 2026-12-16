package disks

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

const TransferVolumeViaLinkTaskType = "disks.TransferVolumeViaLink"

// The non-cancellable transfer keeps the logical disk ID. NBS copies the data,
// transfers leadership, and removes the source.
// Overlay transfers require a ready base for the same image checkpoint.
// Placement groups, local volumes, and direct-mirror groups are unsupported.
type transferVolumeViaLinkTask struct {
	nbsFactory   nbs.Factory
	cellSelector cells.CellSelector
	storage      resources.Storage
	scheduler    tasks.Scheduler
	poolStorage  storage.Storage
	request      *protos.TransferVolumeViaLinkRequest
	state        *protos.TransferVolumeViaLinkTaskState
}

////////////////////////////////////////////////////////////////////////////////

func validateVolumeTransferRequest(
	req *protos.TransferVolumeViaLinkRequest,
) error {

	if req.GetLogicalDiskId() == "" {
		return errors.NewNonCancellableErrorf("logical disk ID must be specified")
	}

	if req.GetExpectedSourceCreateTaskId() == "" ||
		req.GetExpectedSourceCellId() == "" {

		return errors.NewNonCancellableErrorf(
			"expected source disk identity must be specified: create task %q, cell %q",
			req.GetExpectedSourceCreateTaskId(),
			req.GetExpectedSourceCellId(),
		)
	}

	return nil
}

func volumeLinkDiskID(disk *types.Disk) *disk_manager.DiskId {
	if disk == nil {
		return nil
	}

	return &disk_manager.DiskId{ZoneId: disk.ZoneId, DiskId: disk.DiskId}
}

func transferInterrupted(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		errors.Is(err, errors.NewWrongGenerationError()) ||
		errors.Is(err, errors.NewInterruptExecutionError())
}

func saveVolumeTransferState(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	err := execCtx.SaveState(ctx)
	if err != nil && !transferInterrupted(ctx, err) {
		return errors.NewRetriableErrorf("save transfer state: %v", err)
	}

	return err
}

////////////////////////////////////////////////////////////////////////////////

// If the save fails, the runner may serialize the state again. Keep the
// previous step because the RPC has not yet been sent.
func (t *transferVolumeViaLinkTask) saveIntent(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	step protos.TransferStep,
) error {

	previous := t.state.Step
	t.state.Step = step
	err := saveVolumeTransferState(ctx, execCtx)
	if err != nil {
		t.state.Step = previous
	}

	return err
}

func (t *transferVolumeViaLinkTask) logicalSource() *types.Disk {
	return &types.Disk{
		ZoneId: t.request.ExpectedSourceCellId,
		DiskId: t.request.LogicalDiskId,
	}
}

func (t *transferVolumeViaLinkTask) validateSourceIdentity(
	meta *resources.DiskMeta,
) error {

	req := t.request
	if meta == nil {
		return errors.NewNonRetriableErrorf("disk %q is missing", req.LogicalDiskId)
	}

	if meta.CreateTaskID != req.ExpectedSourceCreateTaskId ||
		meta.ZoneID != req.ExpectedSourceCellId {

		return errors.NewNonRetriableErrorf(
			"disk %q changed since scheduling: "+
				"expected create task %q in cell %q, got create task %q in cell %q",
			req.LogicalDiskId,
			req.ExpectedSourceCreateTaskId,
			req.ExpectedSourceCellId,
			meta.CreateTaskID,
			meta.ZoneID,
		)
	}

	return nil
}

func (t *transferVolumeViaLinkTask) lockDisk(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) (*resources.DiskMeta, error) {

	// Preparation holds the execution-context mutex. Capture the task ID first.
	params := resources.LockDiskParams{
		DiskID: t.request.LogicalDiskId,
		TaskID: execCtx.GetTaskID(),
	}

	previous := t.state.Step
	if previous == protos.TransferStep_LockDisk {
		t.state.Step = protos.TransferStep_PrepareTarget
	}

	var meta *resources.DiskMeta
	var lockErr error
	err := execCtx.SaveStateWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			meta, lockErr = t.storage.LockDisk(ctx, tx, params)
			if lockErr == nil {
				lockErr = t.validateSourceIdentity(meta)
			}

			return lockErr
		},
	)
	if err == nil {
		return meta, nil
	}

	t.state.Step = previous
	if transferInterrupted(ctx, err) {
		return nil, err
	}

	if errors.Is(lockErr, errors.NewEmptyNonRetriableError()) ||
		errors.IsNonCancellable(lockErr) {

		if previous != protos.TransferStep_LockDisk {
			// A resumed transfer may still have resources to reconcile.
			return nil, t.recoveryError(
				ctx,
				execCtx,
				"reacquire disk lock",
				lockErr,
			)
		}

		return nil, errors.NewNonCancellableError(lockErr)
	}

	return nil, errors.NewRetriableErrorf(
		"lock disk %q: %v",
		params.DiskID,
		err,
	)
}

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *transferVolumeViaLinkTask) Load(request, state []byte) error {
	t.request = &protos.TransferVolumeViaLinkRequest{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	t.state = &protos.TransferVolumeViaLinkTaskState{}

	return proto.Unmarshal(state, t.state)
}

func (t *transferVolumeViaLinkTask) IgnoreRetryLimit() bool {
	// Keep the lock owner runnable until it finishes or rolls back.
	return true
}

func (t *transferVolumeViaLinkTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if err := validateVolumeTransferRequest(t.request); err != nil {
		return err
	}

	if !execCtx.IsNonCancellable() {
		return errors.NewNonCancellableErrorf(
			"%s must be scheduled as non-cancellable",
			TransferVolumeViaLinkTaskType,
		)
	}

	switch t.state.Step {
	case protos.TransferStep_Done:
		return nil
	case protos.TransferStep_DeleteTarget, protos.TransferStep_ReleaseDisk,
		protos.TransferStep_Failed:
		return t.cleanupAndFail(ctx, execCtx)
	case protos.TransferStep_LockDisk, protos.TransferStep_PrepareTarget,
		protos.TransferStep_CreateLink, protos.TransferStep_WaitForLink,
		protos.TransferStep_RemoveTag, protos.TransferStep_CleanSource,
		protos.TransferStep_CommitTransfer:
		// Recheck ownership and disk identity on every active step.
	default:
		return errors.NewRetriableErrorf("unknown transfer step %v", t.state.Step)
	}

	meta, err := t.lockDisk(ctx, execCtx)
	if err != nil {
		return err
	}

	err = t.copyVolume(ctx, execCtx, meta)
	if err == nil || transferInterrupted(ctx, err) || errors.CanRetry(err) {
		return err
	}

	// Only preparation can fail before the first create-link RPC.
	if t.state.Step != protos.TransferStep_PrepareTarget ||
		t.state.RecoveryRequired {

		return t.recoveryError(ctx, execCtx, "volume transfer", err)
	}

	t.state.Step = protos.TransferStep_DeleteTarget
	t.state.ErrorMessage = errors.ErrorForTracing(err)
	if err := saveVolumeTransferState(ctx, execCtx); err != nil {
		return err
	}

	return t.cleanupAndFail(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	return errors.NewNonCancellableErrorf(
		"%s does not support cancellation yet",
		TransferVolumeViaLinkTaskType,
	)
}

func (t *transferVolumeViaLinkTask) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &disk_manager.TransferVolumeViaLinkMetadata{
		LinkUuid:         t.state.LinkUUID,
		Status:           t.state.Status,
		LogicalDiskId:    t.request.LogicalDiskId,
		SrcDisk:          volumeLinkDiskID(t.state.SrcDisk),
		DstDisk:          volumeLinkDiskID(t.state.DstDisk),
		ErrorMessage:     t.state.ErrorMessage,
		RecoveryRequired: t.state.RecoveryRequired,
	}, nil
}

func (t *transferVolumeViaLinkTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
