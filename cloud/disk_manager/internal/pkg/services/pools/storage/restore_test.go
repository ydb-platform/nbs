package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

func TestStorageYDBRestoreBaseDiskBatches(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	slot := func(baseDiskID, id string) RestoredBaseDiskSlot {
		return RestoredBaseDiskSlot{
			BaseDiskID:   baseDiskID,
			CheckpointID: "image",
			BaseDiskSize: 32 << 20,
			Slot: Slot{
				OverlayDisk: &types.Disk{
					DiskId: id,
					ZoneId: "cell",
				},
				OverlayDiskKind: types.DiskKind_DISK_KIND_SSD,
				OverlayDiskSize: 32 << 20,
			},
		}
	}

	require.NoError(
		t,
		storage.RestoreBaseDiskSlots(
			ctx,
			[]RestoredBaseDiskSlot{
				slot("base-a", "first"),
				slot("base-a", "second"),
				slot("base-b", "third"),
			},
		),
	)
	// Simulate cancellation with only the first transaction committed.
	deleting, err := storage.GetBaseDisksToDelete(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, deleting)
	require.NoError(t, storage.CheckConsistency(ctx))
	require.NoError(
		t,
		storage.RestoreBaseDiskSlots(
			ctx,
			[]RestoredBaseDiskSlot{slot("base-c", "fourth")},
		),
	)
	// Replaying a committed batch must not double-count the slot.
	require.NoError(
		t,
		storage.RestoreBaseDiskSlots(
			ctx,
			[]RestoredBaseDiskSlot{slot("base-c", "fourth")},
		),
	)
	// Slot releases resume only after every batch has been restored.
	_, err = storage.ReleaseBaseDiskSlot(
		ctx,
		&types.Disk{DiskId: "first", ZoneId: "cell"},
	)
	require.NoError(t, err)
	deleting, err = storage.GetBaseDisksToDelete(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, deleting)
	_, err = storage.ReleaseBaseDiskSlot(
		ctx,
		&types.Disk{
			DiskId: "second",
			ZoneId: "cell",
		},
	)
	require.NoError(t, err)
	deleting, err = storage.GetBaseDisksToDelete(ctx, 10)
	require.NoError(t, err)
	require.Len(t, deleting, 1)
	require.Equal(t, "base-a", deleting[0].ID)
	for _, id := range []string{"third", "fourth"} {
		_, err = storage.ReleaseBaseDiskSlot(
			ctx,
			&types.Disk{DiskId: id, ZoneId: "cell"},
		)
		require.NoError(t, err)
	}

	deleting, err = storage.GetBaseDisksToDelete(ctx, 10)
	require.NoError(t, err)
	require.Len(t, deleting, 3)
	require.NoError(t, storage.CheckConsistency(ctx))
}

func TestStorageYDBRestoreBaseDiskBatchIsAtomic(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)
	valid := RestoredBaseDiskSlot{
		BaseDiskID:   "base-a",
		CheckpointID: "image",
		BaseDiskSize: 32 << 20,
		Slot: Slot{
			OverlayDisk:     &types.Disk{DiskId: "overlay", ZoneId: "cell"},
			OverlayDiskKind: types.DiskKind_DISK_KIND_SSD,
			OverlayDiskSize: 32 << 20,
		},
	}

	require.Error(
		t,
		storage.RestoreBaseDiskSlots(
			ctx,
			[]RestoredBaseDiskSlot{valid, {BaseDiskID: "base-b"}},
		),
	)
	require.NoError(t, storage.CheckBaseDiskSlotReleased(ctx, "overlay"))
	require.NoError(t, storage.CheckConsistency(ctx))
	require.NoError(
		t,
		storage.RestoreBaseDiskSlots(
			ctx,
			[]RestoredBaseDiskSlot{valid},
		),
	)
	require.NoError(t, storage.CheckConsistency(ctx))
}
