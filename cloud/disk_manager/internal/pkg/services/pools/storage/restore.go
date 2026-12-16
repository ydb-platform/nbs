package storage

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

// Restore complete base disks and their slots in one transaction. Recovered
// bases stay outside allocation pools. Slot releases must remain suspended
// until restoration completes successfully. Replay cannot count a slot twice.
func (s *storageYDB) RestoreBaseDiskSlots(
	ctx context.Context,
	records []RestoredBaseDiskSlot,
) error {

	return s.db.Execute(
		ctx,
		func(
			ctx context.Context,
			session *persistence.Session,
		) error {

			return s.restoreBaseDiskSlots(ctx, session, records)
		},
	)
}

func (s *storageYDB) restoreBaseDiskSlots(
	ctx context.Context,
	session *persistence.Session,
	records []RestoredBaseDiskSlot,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	for _, r := range records {
		if r.BaseDiskID == "" ||
			r.CheckpointID == "" ||
			r.Slot.OverlayDisk == nil {
			return errors.NewNonRetriableErrorf(
				"invalid recovered slot",
			)
		}

		st := r.Slot
		previous, err := s.getAcquiredSlot(
			ctx,
			tx,
			st.OverlayDisk.DiskId,
		)
		if err != nil {
			return err
		}

		if previous != nil {
			if previous.status != slotStatusAcquired ||
				previous.baseDiskID != r.BaseDiskID ||
				previous.zoneID != st.OverlayDisk.ZoneId ||
				previous.imageID != r.CheckpointID {
				return errors.NewNonRetriableErrorf(
					"conflicting recovered slot for %q",
					st.OverlayDisk.DiskId,
				)
			}

			continue
		}

		found, err := s.findBaseDisk(ctx, tx, r.BaseDiskID)
		if err != nil {
			return err
		}

		var old *baseDisk
		d := baseDisk{
			id:           r.BaseDiskID,
			zoneID:       st.OverlayDisk.ZoneId,
			imageID:      r.CheckpointID,
			checkpointID: r.CheckpointID,
			size:         r.BaseDiskSize,
			status:       baseDiskStatusReady,
		}

		if found != nil {
			if found.fromPool || found.isDoomed() ||
				found.zoneID != d.zoneID ||
				found.checkpointID != d.checkpointID ||
				found.imageID != d.imageID {
				return errors.NewNonRetriableErrorf(
					"conflicting recovered base %q",
					d.id,
				)
			}

			copy := *found
			old = &copy
			d = *found
		}

		sl := slot{
			overlayDiskID:   st.OverlayDisk.DiskId,
			overlayDiskKind: st.OverlayDiskKind,
			overlayDiskSize: st.OverlayDiskSize,
			baseDiskID:      d.id,
			imageID:         d.imageID,
			zoneID:          d.zoneID,
			allottedSlots:   1,
			status:          slotStatusAcquired,
		}

		sl.allottedUnits = s.computeAllottedUnits(&sl)
		d.activeSlots++
		d.activeUnits += sl.allottedUnits
		// This is accounting for draining, not a reconstruction
		// of historical limits.
		d.maxActiveSlots = d.activeSlots
		d.units = d.activeUnits
		if err = s.updateBaseDiskAndSlot(
			ctx,
			tx,
			baseDiskTransition{
				oldState: old,
				state:    &d,
			},
			slotTransition{state: &sl},
		); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}
