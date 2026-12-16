package disks

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// NBS reads the source tag. DM uses the task tag to identify its own target.
const (
	transferSourceTag = "source-disk-id"
	transferTaskTag   = "volume-link-task-id"
)

// NBS expects a bare physical ID for a local leader and cell/disk otherwise.
func transferSourceID(link nbs.VolumeLink) string {
	if link.LeaderCellID == link.FollowerCellID {
		return link.LeaderDiskID
	}

	return link.LeaderCellID + "/" + link.LeaderDiskID
}

func ownsTransferTarget(volume nbs.DiskParams, sourceID, taskID string) bool {
	return volume.Tags[transferTaskTag] == taskID &&
		volume.Tags[transferSourceTag] == sourceID
}

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) volumeLink() nbs.VolumeLink {
	return nbs.VolumeLink{
		LeaderDiskID:   t.state.GetSrcDisk().GetDiskId(),
		LeaderCellID:   t.state.GetSrcDisk().GetZoneId(),
		FollowerDiskID: t.state.GetDstDisk().GetDiskId(),
		FollowerCellID: t.state.GetDstDisk().GetZoneId(),
	}
}

func (t *transferVolumeViaLinkTask) prepare(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	meta *resources.DiskMeta,
) error {

	// After handover the logical ID points to the follower. Keep the
	// physical names saved before CreateVolume or CreateVolumeLink.
	if t.state.Step != protos.TransferStep_PrepareTarget {
		return t.volumeLink().Validate()
	}

	if t.state.SrcDisk == nil || t.state.DstDisk == nil {
		if err := t.resolveVolumes(ctx, meta); err != nil {
			return err
		}
	} else if err := t.volumeLink().Validate(); err != nil {
		return err
	}

	return t.reserveOverlay(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) resolveVolumes(
	ctx context.Context,
	meta *resources.DiskMeta,
) error {

	logicalID := t.request.LogicalDiskId
	if meta.CreatedAt.IsZero() || meta.DeleteTaskID != "" {
		return errors.NewNonRetriableErrorf("disk %q is not ready", logicalID)
	}

	if meta.PlacementGroupID != "" {
		return errors.NewNonRetriableErrorf(
			"placement-group disks are not supported by link transfers yet",
		)
	}

	srcCell := meta.ZoneID
	dstCell := t.request.GetDstCellId()
	if dstCell == "" {
		dstCell = srcCell
	}

	// NBS stops looking for a copy when the requested ID ends in "-copy".
	// After handover, "disk-copy" would no longer resolve to "disk-copy-copy".
	if srcCell == dstCell && strings.HasSuffix(logicalID, "-copy") {
		return errors.NewNonRetriableErrorf(
			"same-cell transfer of logical disk %q ending in -copy is unsupported",
			logicalID,
		)
	}

	if !t.nbsFactory.HasClient(srcCell) || !t.nbsFactory.HasClient(dstCell) {
		return errors.NewNonRetriableErrorf(
			"source or destination cell is not configured: %q, %q",
			srcCell,
			dstCell,
		)
	}

	// The caller can supply the expected public zone to verify both cells.
	if zoneID := t.request.GetZoneId(); zoneID != "" {
		inZone := func(cellID string) bool {
			return cellID == zoneID ||
				t.cellSelector.ZoneContainsCell(zoneID, cellID)
		}

		if !inZone(srcCell) || !inZone(dstCell) {
			return errors.NewNonRetriableErrorf(
				"source cell %q and target cell %q must belong to zone %q",
				srcCell,
				dstCell,
				zoneID,
			)
		}
	}

	if !t.cellSelector.CellsBelongToSameZone(srcCell, dstCell) {
		return errors.NewNonRetriableErrorf(
			"source cell %q and target cell %q must belong to the same public zone",
			srcCell,
			dstCell,
		)
	}

	source, err := t.nbsFactory.GetClient(ctx, srcCell)
	if err != nil {
		return err
	}

	params, err := source.Describe(ctx, logicalID)
	if err != nil {
		return err
	}

	if params.BaseDiskID != "" {
		if params.BaseDiskCheckpointID == "" ||
			(params.Kind != types.DiskKind_DISK_KIND_SSD &&
				params.Kind != types.DiskKind_DISK_KIND_HDD) {

			return errors.NewNonRetriableErrorf(
				"unsupported overlay %q: kind %v, checkpoint %q",
				logicalID,
				params.Kind,
				params.BaseDiskCheckpointID,
			)
		}
	}

	// Toggle L / L-copy only in the same cell. A transfer to another cell
	// uses the logical ID even when NBS resolved the source to L-copy.
	targetID := logicalID
	if srcCell == dstCell && params.DiskID == logicalID {
		targetID += "-copy"
	}

	link := nbs.VolumeLink{
		LeaderDiskID:   params.DiskID,
		LeaderCellID:   srcCell,
		FollowerDiskID: targetID,
		FollowerCellID: dstCell,
	}

	if err := link.Validate(); err != nil {
		return err
	}

	t.state.SrcDisk = &types.Disk{ZoneId: srcCell, DiskId: params.DiskID}
	t.state.DstDisk = &types.Disk{ZoneId: dstCell, DiskId: targetID}
	t.state.SourceBaseDiskId = params.BaseDiskID
	t.state.SourceBaseDiskCheckpointId = params.BaseDiskCheckpointID
	t.state.Kind = params.Kind
	t.state.BlockSize = params.BlockSize
	t.state.BlocksCount = params.BlocksCount
	return nil
}

func (t *transferVolumeViaLinkTask) createTarget(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
	tags string,
) error {

	client, err := t.nbsFactory.GetMultiZoneClient(
		link.LeaderCellID,
		link.FollowerCellID,
	)
	if err != nil {
		return err
	}

	return client.CreateVolumeLinkTarget(
		ctx,
		func() error { return saveVolumeTransferState(ctx, execCtx) },
		link,
		nbs.VolumeLinkTargetParams{
			Tags:                 tags,
			BaseDiskID:           t.state.TargetBaseDiskId,
			BaseDiskCheckpointID: t.state.SourceBaseDiskCheckpointId,
		},
	)
}

// Before retrying CreateVolumeLink after a saved intent, verify that the
// existing follower is still owned by this task and has the expected layout.
func (t *transferVolumeViaLinkTask) checkExistingTarget(
	ctx context.Context,
	target nbs.Client,
	link nbs.VolumeLink,
	taskID string,
) error {

	volume, err := target.DescribeWithoutCopyFallback(ctx, link.FollowerDiskID)
	if err != nil {
		return err
	}

	sourceID := transferSourceID(link)
	if !ownsTransferTarget(volume, sourceID, taskID) {
		return errors.NewNonRetriableErrorf(
			"target %q in cell %q: %s expected %q, got %q; %s expected %q, got %q",
			link.FollowerDiskID,
			link.FollowerCellID,
			transferSourceTag,
			sourceID,
			volume.Tags[transferSourceTag],
			transferTaskTag,
			taskID,
			volume.Tags[transferTaskTag],
		)
	}

	if volume.Kind != t.state.Kind || volume.BlockSize != t.state.BlockSize ||
		volume.BlocksCount != t.state.BlocksCount {

		return errors.NewNonRetriableErrorf(
			"target %q in cell %q: expected kind=%v, block size=%d, blocks=%d; "+
				"got kind=%v, block size=%d, blocks=%d",
			link.FollowerDiskID,
			link.FollowerCellID,
			t.state.Kind,
			t.state.BlockSize,
			t.state.BlocksCount,
			volume.Kind,
			volume.BlockSize,
			volume.BlocksCount,
		)
	}

	baseDiskID := t.state.TargetBaseDiskId
	checkpointID := t.state.SourceBaseDiskCheckpointId
	if volume.BaseDiskID != baseDiskID ||
		volume.BaseDiskCheckpointID != checkpointID {

		return errors.NewNonRetriableErrorf(
			"target %q in cell %q: expected base %q at checkpoint %q, "+
				"got base %q at checkpoint %q",
			link.FollowerDiskID,
			link.FollowerCellID,
			baseDiskID,
			checkpointID,
			volume.BaseDiskID,
			volume.BaseDiskCheckpointID,
		)
	}

	return nil
}

func (t *transferVolumeViaLinkTask) ensureTarget(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
) error {

	target, err := t.nbsFactory.GetClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	sourceID := transferSourceID(link)
	taskID := execCtx.GetTaskID()

	// A comma would start a different tag in NBS's TagsStr format.
	if strings.Contains(sourceID, ",") || strings.Contains(taskID, ",") {
		return errors.NewNonRetriableErrorf(
			"transfer tag values cannot contain commas: source %q, task %q",
			sourceID,
			taskID,
		)
	}

	err = t.checkExistingTarget(ctx, target, link, taskID)
	// Once a link RPC might have reached NBS, a missing follower must
	// go through recovery. Never recreate it under an existing link.
	if err == nil || t.state.Step != protos.TransferStep_PrepareTarget ||
		!nbs.IsNotFoundError(err) {

		return err
	}

	tags := transferSourceTag + "=" + sourceID + "," +
		transferTaskTag + "=" + taskID
	if err := t.createTarget(ctx, execCtx, link, tags); err != nil {
		return err
	}

	// Create may return an existing volume. Verify it before saving the
	// link intent, which is the next durable step.
	return t.checkExistingTarget(ctx, target, link, taskID)
}

func (t *transferVolumeViaLinkTask) deleteTarget(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	link := t.volumeLink()
	target, err := t.nbsFactory.GetClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	volume, err := target.DescribeWithoutCopyFallback(ctx, link.FollowerDiskID)
	if nbs.IsNotFoundError(err) {
		return nil
	}

	if err != nil {
		return err
	}

	// A failed creation can leave a foreign target at the requested name.
	// This task has nothing to roll back on that volume.
	if !ownsTransferTarget(volume, transferSourceID(link), execCtx.GetTaskID()) {
		return nil
	}

	if err := saveVolumeTransferState(ctx, execCtx); err != nil {
		return err
	}

	err = target.DeleteWithoutCopyFallback(ctx, link.FollowerDiskID)
	if nbs.IsNotFoundError(err) {
		return nil
	}

	return err
}

func (t *transferVolumeViaLinkTask) finalizeTarget(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
) error {

	target, err := t.nbsFactory.GetClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	volume, err := target.DescribeWithoutCopyFallback(ctx, link.FollowerDiskID)
	if err != nil {
		return err
	}

	ownerTaskID, hasOwner := volume.Tags[transferTaskTag]
	sourceID, hasSource := volume.Tags[transferSourceTag]
	if !hasOwner && !hasSource && t.state.Step == protos.TransferStep_RemoveTag {
		// Tag removal succeeded before a lost reply or a worker restart.
		return nil
	}

	taskID := execCtx.GetTaskID()
	wantSourceID := transferSourceID(link)
	if ownerTaskID != taskID || (hasSource && sourceID != wantSourceID) {

		return errors.NewNonRetriableErrorf(
			"cannot finalize target %q in cell %q: "+
				"%s expected %q or absent, got %q; %s expected %q, got %q",
			link.FollowerDiskID,
			link.FollowerCellID,
			transferSourceTag,
			wantSourceID,
			sourceID,
			transferTaskTag,
			taskID,
			ownerTaskID,
		)
	}

	// NBS removes the source tag during handover. Never remove it on
	// behalf of a different task if ownership changes between retries.
	if hasSource {
		return errors.NewRetriableErrorf(
			"waiting for NBS to remove %s from target %q in cell %q",
			transferSourceTag,
			link.FollowerDiskID,
			link.FollowerCellID,
		)
	}

	// The client also calls this before retrying a config version conflict.
	saveState := func() error {
		return t.saveIntent(ctx, execCtx, protos.TransferStep_RemoveTag)
	}

	err = target.ModifyTagsWithoutCopyFallback(
		ctx,
		saveState,
		link.FollowerDiskID,
		nil,
		[]string{transferTaskTag + "=" + taskID},
	)
	if err != nil {
		return err
	}

	// NBS may report success when the requested tag no longer matches.
	// Verify both tags before committing the new disk location.
	volume, err = target.DescribeWithoutCopyFallback(ctx, link.FollowerDiskID)
	if err != nil {
		return err
	}

	_, hasOwner = volume.Tags[transferTaskTag]
	_, hasSource = volume.Tags[transferSourceTag]
	if hasOwner || hasSource {
		return errors.NewNonRetriableErrorf(
			"target %q in cell %q still has transfer tags after finalization",
			link.FollowerDiskID,
			link.FollowerCellID,
		)
	}

	return nil
}
