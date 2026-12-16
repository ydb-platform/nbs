package disks

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Only the physical base may change while waiting for the destination pool.
// Recheck the pinned source outside the reservation transaction.
func (t *transferVolumeViaLinkTask) refreshOverlayBase(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	baseDiskID string,
) error {

	src := t.state.SrcDisk
	client, err := t.nbsFactory.GetClient(ctx, src.ZoneId)
	if err != nil {
		return err
	}

	volume, err := client.DescribeWithoutCopyFallback(ctx, src.DiskId)
	if err != nil {
		return err
	}

	if volume.DiskID != src.DiskId || volume.Kind != t.state.Kind ||
		volume.BlockSize != t.state.BlockSize ||
		volume.BlocksCount != t.state.BlocksCount {

		return errors.NewNonRetriableErrorf(
			"source ID or geometry changed during rebase of %q in cell %q",
			src.DiskId,
			src.ZoneId,
		)
	}

	if volume.BaseDiskID != baseDiskID ||
		volume.BaseDiskCheckpointID != t.state.SourceBaseDiskCheckpointId {

		return errors.NewNonRetriableErrorf(
			"cannot confirm rebase of %q in cell %q: "+
				"expected base %q at checkpoint %q, got %q at %q",
			src.DiskId,
			src.ZoneId,
			baseDiskID,
			t.state.SourceBaseDiskCheckpointId,
			volume.BaseDiskID,
			volume.BaseDiskCheckpointID,
		)
	}

	// The next reservation rechecks the slot under the task generation.
	t.state.SourceBaseDiskId = baseDiskID
	if err := saveVolumeTransferState(ctx, execCtx); err != nil {
		return err
	}

	return errors.NewInterruptExecutionError()
}

func (t *transferVolumeViaLinkTask) reserveOverlay(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.state.SourceBaseDiskId == "" || t.state.TargetBaseDiskId != "" {
		return nil
	}

	var info storage.RebaseInfo
	var reserveErr error
	err := execCtx.SaveStateWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			info, reserveErr = t.poolStorage.ReserveOverlayTransferTx(
				ctx,
				tx,
				t.logicalSource(),
				t.state.SourceBaseDiskId,
				t.state.SourceBaseDiskCheckpointId,
				t.state.DstDisk.ZoneId,
			)
			return reserveErr
		},
	)
	if err != nil {
		if transferInterrupted(ctx, err) ||
			errors.Is(reserveErr, errors.NewEmptyNonRetriableError()) {

			return err
		}

		var changed *storage.OverlayBaseChangedError
		if errors.As(reserveErr, &changed) {
			return t.refreshOverlayBase(ctx, execCtx, changed.BaseDiskID)
		}

		return errors.NewRetriableErrorf("reserve overlay slot: %v", err)
	}

	if info.TargetBaseDiskID == "" {
		// The pool is preparing an equivalent base. Keep the disk locked.
		return errors.NewInterruptExecutionError()
	}

	// The next pre-RPC save includes this choice. Until then a restart
	// can recover the same reservation from the pool.
	t.state.TargetBaseDiskId = info.TargetBaseDiskID
	t.state.SlotGeneration = info.SlotGeneration
	return nil
}

func (t *transferVolumeViaLinkTask) finishOverlay(
	ctx context.Context,
	tx *persistence.Transaction,
	commit bool,
) error {

	if t.state.TargetBaseDiskId == "" {
		return nil
	}

	return t.poolStorage.FinishOverlayTransferTx(
		ctx,
		tx,
		storage.RebaseInfo{
			OverlayDisk:      t.logicalSource(),
			BaseDiskID:       t.state.SourceBaseDiskId,
			TargetBaseDiskID: t.state.TargetBaseDiskId,
			TargetZoneID:     t.state.DstDisk.ZoneId,
			SlotGeneration:   t.state.SlotGeneration,
		},
		commit,
	)
}
