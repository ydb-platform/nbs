package restoretests

import (
	"testing"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"

	"github.com/stretchr/testify/require"
)

func TestBackupChunksCopyInventoryIsolationAndReplay(t *testing.T) {
	f := createRestoreFixture(t)
	defer f.teardown()
	store := storage.NewBackupChunksCopyStorage(f.config, f.db, nil, "")
	require.NoError(t, store.CreateTables(f.ctx, "first"))
	require.NoError(t, store.CreateTables(f.ctx, "second"))
	before, err := store.GetCopyInventory(f.ctx, "first")
	require.NoError(t, err)
	require.NoError(t, store.SaveCopyPage(
		f.ctx, "first", before, []string{"one", "two"}, "next", 1,
	))
	require.NoError(t, store.CompleteCopyBatch(f.ctx, "first", 0))
	require.NoError(t, store.CompleteCopyBatch(f.ctx, "first", 0))
	removed, completed, err := store.GetCopyBatch(f.ctx, "first", 0)
	require.NoError(t, err)
	require.True(t, completed)
	require.Empty(t, removed.Chunks)

	require.NoError(t, store.SaveCopyPage(
		f.ctx, "first", before, []string{"one", "two"}, "next", 1,
	))
	ids, err := store.GetCopyBatchIDs(f.ctx, "first", 10)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, ids)
	inventory, err := store.GetCopyInventory(f.ctx, "first")
	require.NoError(t, err)
	require.Equal(t, "next", inventory.Token)
	require.EqualValues(t, 2, inventory.NextBatch)
	require.NoError(t, store.SaveCopyPage(
		f.ctx, "first", inventory, []string{"three"}, "", 1,
	))
	batch, completed, err := store.GetCopyBatch(f.ctx, "first", 2)
	require.NoError(t, err)
	require.False(t, completed)
	require.Equal(t, []string{"three"}, batch.Chunks)
	second, err := store.GetCopyInventory(f.ctx, "second")
	require.NoError(t, err)
	require.Zero(t, second)
	require.NoError(t, store.DropTables(f.ctx, "first"))
	require.NoError(t, store.DropTables(f.ctx, "first"))
	_, err = store.GetCopyInventory(f.ctx, "second")
	require.NoError(t, err)
	require.NoError(t, store.DropTables(f.ctx, "second"))
	require.Error(t, store.CreateTables(f.ctx, "../invalid"))
}
