package storage

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

////////////////////////////////////////////////////////////////////////////////

func newContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

func newYDB(ctx context.Context) (*persistence.YDBClient, error) {
	endpoint := fmt.Sprintf(
		"localhost:%v",
		os.Getenv("DISK_MANAGER_RECIPE_YDB_PORT"),
	)
	database := "/Root"
	rootPath := "disk_manager"

	return persistence.NewYDBClient(
		ctx,
		&persistence_config.PersistenceConfig{
			Endpoint: &endpoint,
			Database: &database,
			RootPath: &rootPath,
		},
		metrics.NewEmptyRegistry(),
	)
}

func newDeletionQueue(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
) zones.DeletionQueue {

	folder := fmt.Sprintf("zones_storage_ydb_test/%v", t.Name())
	config := &server_config.DisabledZonesConfig{StorageFolder: &folder}

	err := CreateYDBTables(ctx, config, db, false /* dropUnusedColumns */)
	require.NoError(t, err)

	return NewDeletionQueue(config, db)
}

////////////////////////////////////////////////////////////////////////////////

func TestDeletionQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	queue := newDeletionQueue(t, ctx, db)

	createdAt := time.Unix(1700000000, 0).UTC()
	disk := zones.DeletionEntry{
		ZoneID:    "zone-a",
		Kind:      zones.DeletionKindDisk,
		ID:        "disk",
		Payload:   zones.DeletionPayload{FillGeneration: 7},
		CreatedAt: createdAt,
	}
	membership := zones.DeletionEntry{
		ZoneID: "zone-a",
		Kind:   zones.DeletionKindPlacementGroupMembership,
		ID:     "group/disk-1,disk-2",
		Payload: zones.DeletionPayload{
			ResourceID:              "group",
			PlacementPartitionIndex: 2,
			DisksToRemove:           []string{"disk-1", "disk-2"},
		},
		CreatedAt: createdAt,
	}
	unavailable := zones.DeletionEntry{
		ZoneID:    "zone-u",
		Kind:      zones.DeletionKindDisk,
		ID:        "disk",
		CreatedAt: createdAt,
	}

	for _, entry := range []zones.DeletionEntry{disk, membership, unavailable} {
		require.NoError(t, queue.Put(ctx, entry))
	}

	// Putting the same call again overwrites the entry.
	require.NoError(t, queue.Put(ctx, disk))

	entries, err := queue.List(ctx, nil, 100)
	require.NoError(t, err)
	require.ElementsMatch(
		t,
		[]zones.DeletionEntry{disk, membership, unavailable},
		entries,
	)

	entries, err = queue.List(ctx, []string{"zone-u"}, 100)
	require.NoError(t, err)
	require.ElementsMatch(t, []zones.DeletionEntry{disk, membership}, entries)

	entries, err = queue.List(ctx, nil, 1)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	require.NoError(t, queue.Remove(ctx, disk))
	// Removing a missing entry is not an error.
	require.NoError(t, queue.Remove(ctx, disk))

	entries, err = queue.List(ctx, []string{"zone-u"}, 100)
	require.NoError(t, err)
	require.Equal(t, []zones.DeletionEntry{membership}, entries)
}

func TestDeletionQueuePutSetsCreationTime(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	queue := newDeletionQueue(t, ctx, db)

	before := time.Now()
	require.NoError(t, queue.Put(ctx, zones.DeletionEntry{
		ZoneID: "zone-a",
		Kind:   zones.DeletionKindDisk,
		ID:     "disk",
	}))

	entries, err := queue.List(ctx, nil, 100)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.False(t, entries[0].CreatedAt.Before(before.Truncate(time.Microsecond)))
}
