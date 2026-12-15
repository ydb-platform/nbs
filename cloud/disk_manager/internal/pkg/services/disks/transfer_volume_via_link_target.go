package disks

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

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

func ownsTransferTarget(volume nbs.PhysicalVolume, sourceID, taskID string) bool {
	return volume.Tags[transferTaskTag] == taskID &&
		volume.Tags[transferSourceTag] == sourceID
}

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) ensureTarget(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	link nbs.VolumeLink,
) error {

	if t.state.LinkCreationStarted || t.state.LinkCreated {
		// NBS may already have removed the source tag during handover.
		return nil
	}

	target, err := t.nbsFactory.GetClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	sourceID := transferSourceID(link)
	taskID := execCtx.GetTaskID()
	// A comma would start a different tag in NBS's TagsStr format.
	if strings.Contains(sourceID, ",") || strings.Contains(taskID, ",") {
		return errors.NewNonRetriableErrorf("transfer tag values cannot contain commas")
	}

	volume, err := target.DescribePhysicalVolume(ctx, link.FollowerDiskID)
	if nbs.IsNotFoundError(err) {
		client, err := t.nbsFactory.GetMultiZoneClient(
			link.LeaderCellID,
			link.FollowerCellID,
		)
		if err != nil {
			return err
		}

		tags := transferSourceTag + "=" + sourceID + "," + transferTaskTag + "=" + taskID
		err = client.CreateVolumeLinkTarget(
			ctx,
			func() error { return saveVolumeTransferState(ctx, execCtx) },
			link,
			tags,
		)
		if err != nil {
			return err
		}

		// An idempotent Create may have found a volume created by someone
		// else. Verify the actual target before authorizing the link.
		created, err := target.DescribePhysicalVolume(ctx, link.FollowerDiskID)
		if err != nil {
			return err
		}

		volume = created
	} else if err != nil {
		return err
	}

	if !ownsTransferTarget(volume, sourceID, taskID) {
		return errors.NewNonRetriableErrorf(
			"volume %q in cell %q does not belong to transfer %q",
			link.FollowerDiskID,
			link.FollowerCellID,
			taskID,
		)
	}

	if !volume.HasKind(t.state.Kind) || volume.BlockSize != t.state.BlockSize ||
		volume.BlocksCount != t.state.BlocksCount {

		return errors.NewNonRetriableErrorf(
			"target %q in cell %q has a different kind, block size or block count",
			link.FollowerDiskID,
			link.FollowerCellID,
		)
	}

	if t.state.TargetCreated {
		return nil
	}

	t.state.TargetCreated = true
	return saveVolumeTransferState(ctx, execCtx)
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

	volume, err := target.DescribePhysicalVolume(ctx, link.FollowerDiskID)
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

	err = target.DeletePhysicalVolume(ctx, link.FollowerDiskID)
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

	volume, err := target.DescribePhysicalVolume(ctx, link.FollowerDiskID)
	if err != nil {
		return err
	}

	owner, hasOwner := volume.Tags[transferTaskTag]
	source, hasSource := volume.Tags[transferSourceTag]
	if !hasOwner && !hasSource && t.state.TagRemovalStarted {
		// Tag removal succeeded before a lost reply or a worker restart.
		return nil
	}

	if owner != execCtx.GetTaskID() ||
		(hasSource && source != transferSourceID(link)) {

		return errors.NewNonRetriableErrorf(
			"ownership of target %q in cell %q changed before finalization",
			link.FollowerDiskID,
			link.FollowerCellID,
		)
	}

	tags := []string{transferTaskTag + "=" + owner}
	if hasSource {
		// NBS may already have removed this tag during handover.
		tags = append(tags, transferSourceTag+"="+source)
	}

	// Fence this execution and persist why the next worker may find no tags.
	wasStarted := t.state.TagRemovalStarted
	t.state.TagRemovalStarted = true
	if err := saveVolumeTransferState(ctx, execCtx); err != nil {
		t.state.TagRemovalStarted = wasStarted
		return err
	}

	// A version conflict returns to Run, which re-reads both ownership tags.
	err = target.RemoveVolumeTags(
		ctx,
		link.FollowerDiskID,
		volume.ConfigVersion,
		tags,
	)
	if err != nil {
		return err
	}

	// ModifyTags can return success without an alter if the supplied key/value
	// pairs no longer exist. Confirm removal before relocating the catalog.
	volume, err = target.DescribePhysicalVolume(ctx, link.FollowerDiskID)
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
