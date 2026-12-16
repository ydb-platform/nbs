package storage

import (
	"context"
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// A rebase may finish while the destination pool is preparing a base.
// The caller must confirm the new source base in NBS before reserving it.
type OverlayBaseChangedError struct {
	BaseDiskID string
}

func (e *OverlayBaseChangedError) Error() string {
	return fmt.Sprintf("overlay base changed to %q", e.BaseDiskID)
}

////////////////////////////////////////////////////////////////////////////////

// Only owned blocks are copied. The inherited data must come from the
// same image checkpoint, even if the physical base IDs differ.
func (d *baseDisk) hasCheckpoint(cellID, imageID, checkpointID string) bool {
	return d.zoneID == cellID && d.imageID == imageID &&
		d.checkpointID == checkpointID
}

// Local transfers pin the current slot. Remote ones reserve a second base.
// An empty ID means the slot does not describe this transfer.
func (s *slot) transferBaseID(targetCellID string) string {
	if s.targetZoneID != targetCellID || targetCellID == "" {
		return ""
	}

	if s.zoneID != targetCellID {
		return s.targetBaseDiskID
	}

	if s.targetBaseDiskID != "" {
		return ""
	}

	return s.baseDiskID
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) ReserveOverlayTransferTx(
	ctx context.Context,
	tx *persistence.Transaction,
	source *types.Disk,
	baseDiskID string,
	checkpointID string,
	targetCellID string,
) (RebaseInfo, error) {

	slot, err := s.getAcquiredSlot(ctx, tx, source.DiskId)
	if err != nil {
		return RebaseInfo{}, err
	}

	if slot == nil || slot.status != slotStatusAcquired ||
		slot.zoneID != source.ZoneId || slot.baseDiskID == "" {

		return RebaseInfo{}, errors.NewNonRetriableErrorf(
			"no active slot for disk %q in cell %q",
			source.DiskId,
			source.ZoneId,
		)
	}

	// Rebase updates NBS first and commits the new slot afterwards.
	if slot.targetZoneID == "" && slot.targetBaseDiskID != "" {
		return RebaseInfo{}, errors.NewInterruptExecutionError()
	}

	if slot.baseDiskID != baseDiskID {
		return RebaseInfo{}, &OverlayBaseChangedError{BaseDiskID: slot.baseDiskID}
	}

	base, err := s.findBaseDisk(ctx, tx, baseDiskID)
	if err != nil {
		return RebaseInfo{}, err
	}

	if base == nil || slot.imageID == "" || checkpointID == "" ||
		targetCellID == "" ||
		!base.hasCheckpoint(source.ZoneId, slot.imageID, checkpointID) {

		return RebaseInfo{}, errors.NewNonRetriableErrorf(
			"cannot verify base %q at checkpoint %q for disk %q",
			baseDiskID,
			checkpointID,
			source.DiskId,
		)
	}

	info := RebaseInfo{
		OverlayDisk:    source,
		BaseDiskID:     baseDiskID,
		TargetZoneID:   targetCellID,
		SlotGeneration: slot.generation,
	}

	if slot.targetZoneID != "" || slot.targetBaseDiskID != "" {
		// A retry must reuse the reservation even if the pool is now full.
		info.TargetBaseDiskID = slot.transferBaseID(targetCellID)
		if info.TargetBaseDiskID == "" {
			return RebaseInfo{}, errors.NewNonRetriableErrorf(
				"slot of disk %q is already being moved",
				source.DiskId,
			)
		}

		if source.ZoneId == targetCellID {
			return info, nil
		}

		target, err := s.findBaseDisk(ctx, tx, info.TargetBaseDiskID)
		if err != nil {
			return RebaseInfo{}, err
		}

		if target == nil || target.status != baseDiskStatusReady ||
			!target.hasCheckpoint(targetCellID, slot.imageID, checkpointID) {

			return RebaseInfo{}, errors.NewNonRetriableErrorf(
				"cannot reuse target base %q for disk %q",
				info.TargetBaseDiskID,
				source.DiskId,
			)
		}

		return info, nil
	}

	info.SlotGeneration++
	if source.ZoneId == targetCellID {
		// Retirement skips slots with a target zone. No new capacity is
		// required when the follower uses the original base.
		info.TargetBaseDiskID = baseDiskID
		old := *slot
		slot.generation = info.SlotGeneration
		slot.targetZoneID = targetCellID
		return info, s.updateSlot(ctx, tx, slotTransition{
			oldState: &old,
			state:    slot,
		})
	}

	configured, err := s.isPoolConfiguredTx(ctx, tx, slot.imageID, targetCellID)
	if err != nil {
		return RebaseInfo{}, err
	}

	if !configured {
		return RebaseInfo{}, errors.NewNonRetriableErrorf(
			"no pool for image %q in cell %q",
			slot.imageID,
			targetCellID,
		)
	}

	candidates, err := s.getFreeBaseDisks(ctx, tx, slot.imageID, targetCellID)
	if err != nil {
		return RebaseInfo{}, err
	}

	for _, candidate := range candidates {
		if candidate.status != baseDiskStatusReady || candidate.retiring ||
			!candidate.hasCheckpoint(targetCellID, slot.imageID, checkpointID) ||
			!candidate.hasFreeSlots() {

			continue
		}

		slot.generation = info.SlotGeneration
		info.TargetBaseDiskID = candidate.id
		return info, s.reserveSlotTarget(ctx, tx, *slot, candidate, targetCellID)
	}

	// Zero-capacity pools are populated on demand. The caller commits this
	// request with its task generation and retries before creating a follower.
	err = s.createPoolIfNecessary(ctx, tx, slot.imageID, targetCellID)
	return RebaseInfo{}, err
}

func (s *storageYDB) FinishOverlayTransferTx(
	ctx context.Context,
	tx *persistence.Transaction,
	info RebaseInfo,
	commit bool,
) error {

	id := info.OverlayDisk.DiskId
	slot, err := s.getAcquiredSlot(ctx, tx, id)
	if err != nil {
		return err
	}

	if slot == nil || slot.status != slotStatusAcquired ||
		slot.generation != info.SlotGeneration ||
		slot.zoneID != info.OverlayDisk.ZoneId ||
		slot.baseDiskID != info.BaseDiskID ||
		info.TargetBaseDiskID == "" ||
		slot.transferBaseID(info.TargetZoneID) != info.TargetBaseDiskID {

		return errors.NewNonRetriableErrorf(
			"overlay reservation changed for disk %q at generation %v",
			id,
			info.SlotGeneration,
		)
	}

	if info.OverlayDisk.ZoneId == info.TargetZoneID {
		old := *slot
		slot.targetZoneID = ""
		return s.updateSlot(ctx, tx, slotTransition{oldState: &old, state: slot})
	}

	return s.finishSlotRelocation(ctx, tx, *slot, commit)
}
