package storage

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	performance_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance/config"
	pools_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/config"
	storage_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

////////////////////////////////////////////////////////////////////////////////

func makeDefaultConfig() *pools_config.PoolsConfig {
	maxActiveSlots := uint32(10)
	maxBaseDisksInflight := uint32(5)
	maxBaseDiskUnits := uint32(100)
	// TODO: remove after deployment of this version is finished.
	holdBaseDisksWithInflightDependents := true

	return &pools_config.PoolsConfig{
		MaxActiveSlots:                      &maxActiveSlots,
		MaxBaseDisksInflight:                &maxBaseDisksInflight,
		MaxBaseDiskUnits:                    &maxBaseDiskUnits,
		HoldBaseDisksWithInflightDependents: &holdBaseDisksWithInflightDependents,
	}
}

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

func newStorageWithConfig(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	config *pools_config.PoolsConfig,
	registry metrics.Registry,
) Storage {

	folder := fmt.Sprintf("storage_ydb_test/%v", t.Name())
	config.StorageFolder = &folder

	err := CreateYDBTables(ctx, config, db, false /* dropUnusedColumns */)
	require.NoError(t, err)

	storage, err := NewStorage(
		config,
		&performance_config.PerformanceConfig{},
		db,
		registry,
	)
	require.NoError(t, err)

	return storage
}

func newStorage(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
) Storage {

	return newStorageWithConfig(
		t,
		ctx,
		db,
		makeDefaultConfig(),
		metrics.NewEmptyRegistry(),
	)
}

// Cancel after a successful read, before the storage callback returns.
type cancelAfterBaseDiskReadMetrics struct {
	storage_metrics.Metrics
	callName string
	cancel   context.CancelFunc
}

func (m *cancelAfterBaseDiskReadMetrics) StatCall(name string) func(err *error) {
	finish := m.Metrics.StatCall(name)

	return func(err *error) {
		finish(err)
		if name == m.callName && *err == nil {
			m.cancel()
		}
	}
}

////////////////////////////////////////////////////////////////////////////////

func baseDiskShouldBeDeletedSoon(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	baseDisk BaseDisk,
) bool {

	toDelete, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)

	for _, d := range toDelete {
		if d.ID == baseDisk.ID {
			return true
		}
	}

	return false
}

////////////////////////////////////////////////////////////////////////////////

func relocateOverlayDisk(
	ctx context.Context,
	db *persistence.YDBClient,
	storage Storage,
	overlayDisk *types.Disk,
	targetZoneID string,
) (RebaseInfo, error) {

	var rebaseInfo RebaseInfo

	err := db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			tx, err := session.BeginRWTransaction(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			rebaseInfo, err = storage.RelocateOverlayDiskTx(ctx, tx, overlayDisk, targetZoneID)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		},
	)

	return rebaseInfo, err
}

////////////////////////////////////////////////////////////////////////////////

func normalizeBaseDisk(disk BaseDisk) BaseDisk {
	disk.FreeSlots = 0
	return disk
}

func normalizeBaseDisks(disks []BaseDisk) []BaseDisk {
	for i := range disks {
		disks[i].FreeSlots = 0
	}
	return disks
}

////////////////////////////////////////////////////////////////////////////////

func TestStorageYDBListAllBaseDiskStatesInZone(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	storage := newStorage(t, ctx, db)

	var values []persistence.Value
	var expected []BaseDiskState
	zoneIDs := []string{"zone-a", "zone-b"}

	statuses := []struct {
		status baseDiskStatus
		name   string
	}{
		{baseDiskStatusScheduling, "scheduling"},
		{baseDiskStatusCreating, "creating"},
		{baseDiskStatusReady, "ready"},
		{baseDiskStatusDeleting, "deleting"},
		{baseDiskStatusDeleted, "deleted"},
		{baseDiskStatusCreationFailed, "creation_failed"},
	}

	for _, zoneID := range zoneIDs {
		for i, tc := range statuses {
			deletedAt := time.Unix(0, 0).UTC()
			if tc.status == baseDiskStatusDeleted {
				deletedAt = time.Date(2024, time.January, 1, 0, 0, 0, int(time.Microsecond), time.UTC)
			}

			disk := baseDisk{
				id:           zoneID + "-" + tc.name,
				imageID:      fmt.Sprintf("image-%d", i%2),
				zoneID:       zoneID,
				status:       tc.status,
				fromPool:     i%2 == 0,
				createTaskID: "create-" + tc.name,
				deletedAt:    deletedAt,
			}

			values = append(values, disk.structValue())

			if zoneID == "zone-a" {
				expected = append(expected, BaseDiskState{
					ID:           disk.id,
					ZoneID:       zoneID,
					Status:       tc.name,
					CreateTaskID: disk.createTaskID,
					DeletedAt:    deletedAt,
				})
			}
		}
	}

	// Seed persisted states directly, without lifecycle transitions or pool configs.
	res, err := db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $base_disks as List<%v>;

		upsert into base_disks
		select * from AS_TABLE($base_disks)
	`, storage.(*storageYDB).tablesPath, baseDiskStructTypeString()),
		persistence.ValueParam("$base_disks", persistence.ListValue(values...)),
	)
	require.NoError(t, err)
	require.NoError(t, res.Close())

	t.Run("all states in selected cell", func(t *testing.T) {
		disks, err := storage.ListAllBaseDiskStatesInZone(ctx, "zone-a")
		require.NoError(t, err)
		for i := range disks {
			disks[i].DeletedAt = disks[i].DeletedAt.UTC()
		}
		require.ElementsMatch(t, expected, disks)
	})
	t.Run("empty cell", func(t *testing.T) {
		disks, err := storage.ListAllBaseDiskStatesInZone(ctx, "zone-empty")
		require.NoError(t, err)
		require.Empty(t, disks)
	})

	t.Run("cancelled read", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		disks, err := storage.ListAllBaseDiskStatesInZone(cancelledCtx, "zone-a")
		require.Error(t, err)
		require.Nil(t, disks)
	})

	t.Run("cancelled after read", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		s := storage.(*storageYDB)
		originalMetrics := s.metrics
		s.metrics = &cancelAfterBaseDiskReadMetrics{
			Metrics:  originalMetrics,
			callName: "listAllBaseDiskStatesInZone",
			cancel:   cancel,
		}
		t.Cleanup(func() { s.metrics = originalMetrics })

		disks, err := storage.ListAllBaseDiskStatesInZone(cancelledCtx, "zone-a")
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, disks)
	})
}

func TestStorageYDBGetBaseDiskStates(t *testing.T) {
	const matchingDiskCount = 1001

	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	epoch := time.Unix(0, 0).UTC()
	deletedAt := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	disks := []baseDisk{
		{id: "ready", zoneID: "zone-a", status: baseDiskStatusReady, createTaskID: "create-ready", deletedAt: epoch},
		{id: "deleted", zoneID: "zone-b", status: baseDiskStatusDeleted, createTaskID: "create-deleted", deletedAt: deletedAt},
		{id: "not-requested", zoneID: "zone-a", status: baseDiskStatusReady, deletedAt: epoch},
	}
	var bulkIDs []string
	var expectedBulkStates []BaseDiskState

	for i := 0; i < matchingDiskCount; i++ {
		id := fmt.Sprintf("bulk-%d", i)
		disks = append(disks, baseDisk{
			id: id, zoneID: "zone-a", status: baseDiskStatusReady, deletedAt: epoch,
		})

		bulkIDs = append(bulkIDs, id)
		expectedBulkStates = append(expectedBulkStates, BaseDiskState{
			ID: id, ZoneID: "zone-a", Status: "ready", DeletedAt: epoch,
		})
	}

	var values []persistence.Value
	for _, disk := range disks {
		values = append(values, disk.structValue())
	}

	res, err := db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $base_disks as List<%v>;

		upsert into base_disks
		select * from AS_TABLE($base_disks)
	`, storage.(*storageYDB).tablesPath, baseDiskStructTypeString()),
		persistence.ValueParam("$base_disks", persistence.ListValue(values...)),
	)
	require.NoError(t, err)
	require.NoError(t, res.Close())

	t.Run("requested IDs across cells and statuses", func(t *testing.T) {
		states, err := storage.GetBaseDiskStates(ctx, []string{"ready", "deleted", "missing"})
		require.NoError(t, err)
		for i := range states {
			states[i].DeletedAt = states[i].DeletedAt.UTC()
		}

		require.ElementsMatch(t, []BaseDiskState{
			{ID: "ready", ZoneID: "zone-a", Status: "ready", CreateTaskID: "create-ready", DeletedAt: epoch},
			{ID: "deleted", ZoneID: "zone-b", Status: "deleted", CreateTaskID: "create-deleted", DeletedAt: deletedAt},
		}, states)
	})

	t.Run("more than 1000 matching IDs", func(t *testing.T) {
		states, err := storage.GetBaseDiskStates(ctx, bulkIDs)
		require.NoError(t, err)
		for i := range states {
			states[i].DeletedAt = states[i].DeletedAt.UTC()
		}

		require.ElementsMatch(t, expectedBulkStates, states)
	})

	t.Run("missing IDs", func(t *testing.T) {
		states, err := storage.GetBaseDiskStates(ctx, []string{"missing"})
		require.NoError(t, err)
		require.Empty(t, states)
	})

	t.Run("cancelled read", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()

		states, err := storage.GetBaseDiskStates(cancelledCtx, []string{"ready", "deleted"})
		require.Error(t, err)
		require.Nil(t, states)
	})

	t.Run("cancelled after read", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		s := storage.(*storageYDB)
		originalMetrics := s.metrics
		s.metrics = &cancelAfterBaseDiskReadMetrics{
			Metrics:  originalMetrics,
			callName: "findBaseDisks",
			cancel:   cancel,
		}
		t.Cleanup(func() { s.metrics = originalMetrics })

		states, err := storage.GetBaseDiskStates(cancelledCtx, []string{"ready", "deleted"})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, states)
	})
}

////////////////////////////////////////////////////////////////////////////////

// Reproduce the persisted idle candidate becoming busy before retirement in
// https://github.com/ydb-platform/nbs/issues/6684. Use sequential storage calls
// to force the interleaving without relying on goroutine scheduling or sleeps.
func TestStorageYDBIdleCleanupRaceWithAcquire(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		capacity       uint32
		acquireOverlay bool
		useSource      bool
		useOwnSource   bool
		deletePool     bool
		raiseCapacity  bool
	}{
		{
			name:           "zero_capacity_using_own_source",
			acquireOverlay: true,
			useOwnSource:   true,
		},
		{
			name:           "zero_capacity_with_source",
			acquireOverlay: true,
			useSource:      true,
		},
		{
			name:           "nonzero_capacity_without_source",
			capacity:       1,
			acquireOverlay: true,
		},
		{
			name:           "deleted_pool_using_own_source",
			acquireOverlay: true,
			useOwnSource:   true,
			deletePool:     true,
		},
		{
			name:           "capacity_restored_before_scheduling",
			acquireOverlay: true,
			useOwnSource:   true,
			raiseCapacity:  true,
		},
		{
			name:           "zero_capacity_without_source",
			acquireOverlay: true,
		},
		{
			name:         "zero_capacity_without_concurrent_acquire",
			useOwnSource: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(newContext())
			defer cancel()

			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(ctx)

			maxActiveSlots := uint32(640)
			config := makeDefaultConfig()
			config.MaxActiveSlots = &maxActiveSlots
			config.MaxBaseDiskUnits = &maxActiveSlots
			storage := newStorageWithConfig(
				t, ctx, db, config, metrics.NewEmptyRegistry(),
			)

			err = storage.ConfigurePool(ctx, "image", "zone", 640, 0)
			require.NoError(t, err)
			baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Len(t, baseDisks, 1)
			baseDisks[0].CreateTaskID = "create_source"
			err = storage.BaseDisksScheduled(ctx, baseDisks)
			require.NoError(t, err)
			err = storage.BaseDiskCreated(ctx, baseDisks[0])
			require.NoError(t, err)

			// Backdate only the fixture timestamp so a real positive TTL has
			// expired; do not sleep for the TTL or alter production configuration.
			err = db.Execute(
				ctx,
				func(ctx context.Context, session *persistence.Session) error {
					_, err := session.ExecuteRW(ctx, fmt.Sprintf(`
						--!syntax_v1
						pragma TablePathPrefix = "%v";
						declare $id as Utf8;
						declare $idle_since as Timestamp;

						update base_disks
						set idle_since = $idle_since
						where id = $id
					`, storage.(*storageYDB).tablesPath),
						persistence.ValueParam(
							"$id", persistence.UTF8Value(baseDisks[0].ID),
						),
						persistence.ValueParam(
							"$idle_since",
							persistence.TimestampValue(time.Now().Add(-2*time.Hour)),
						),
					)
					return err
				},
			)
			require.NoError(t, err)

			idleDisks, err := storage.GetIdleBaseDisks(
				ctx, "image", "zone", time.Hour, 1,
			)
			require.NoError(t, err)
			require.Len(t, idleDisks, 1)
			require.Equal(t, baseDisks[0].ID, idleDisks[0].ID)
			require.Equal(t, uint64(640), idleDisks[0].FreeSlots)

			// The optimizer has persisted idleDisks and reduces capacity before
			// retiring them. Acquire can still choose the ready B1 at capacity=0.
			err = storage.ConfigurePool(
				ctx, "image", "zone", testCase.capacity, 0,
			)
			require.NoError(t, err)

			overlayDisk := &types.Disk{ZoneId: "zone", DiskId: "overlay"}
			if testCase.acquireOverlay {
				acquired, err := storage.AcquireBaseDiskSlot(
					ctx, "image", Slot{OverlayDisk: overlayDisk},
				)
				require.NoError(t, err)
				require.Equal(t, idleDisks[0].ID, acquired.ID)
				currentIdle, err := storage.GetIdleBaseDisks(
					ctx, "image", "zone", time.Hour, 1,
				)
				require.NoError(t, err)
				require.Empty(t, currentIdle, "B1 is no longer idle")
			}

			if testCase.deletePool {
				require.NoError(t, storage.DeletePool(ctx, "image", "zone"))
			}

			var srcDisk *types.Disk
			if testCase.useSource {
				srcDisk = &types.Disk{ZoneId: "zone", DiskId: idleDisks[0].ID}
			}
			retire := func() ([]RebaseInfo, error) {
				if testCase.useOwnSource {
					return storage.RetireBaseDiskUsingBaseDiskAsSource(
						ctx, idleDisks[0].ID, 0,
					)
				}
				return storage.RetireBaseDisk(
					ctx, idleDisks[0].ID, srcDisk, 0,
				)
			}
			rebaseInfos, err := retire()
			require.NoError(t, err)

			if !testCase.acquireOverlay {
				require.Empty(t, rebaseInfos)
				retired, err := storage.IsBaseDiskRetired(ctx, idleDisks[0].ID)
				require.NoError(t, err)
				require.True(t, retired)
				toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
				require.NoError(t, err)
				require.Empty(t, toSchedule)
				require.NoError(t, storage.CheckConsistency(ctx))
				return
			}

			require.Len(t, rebaseInfos, 1)
			info := rebaseInfos[0]
			require.Equal(t, overlayDisk.ZoneId, info.OverlayDisk.ZoneId)
			require.Equal(t, overlayDisk.DiskId, info.OverlayDisk.DiskId)
			require.Equal(t, idleDisks[0].ID, info.BaseDiskID)
			require.NotEmpty(t, info.TargetBaseDiskID)
			require.NotEqual(t, info.BaseDiskID, info.TargetBaseDiskID)

			if !testCase.deletePool && testCase.capacity == 0 {
				// Retirement preserves the configured capacity.
				poolInfos, err := storage.GetReadyPoolInfos(ctx)
				require.NoError(t, err)
				require.Len(t, poolInfos, 1)
				require.Zero(t, poolInfos[0].Capacity)
			}

			if testCase.raiseCapacity {
				// Another acquire cannot use the scheduling target and raises
				// capacity from 0 to 1, making both scheduler paths eligible.
				_, err := storage.AcquireBaseDiskSlot(ctx, "image", Slot{
					OverlayDisk: &types.Disk{
						ZoneId: "zone",
						DiskId: "another_overlay",
					},
				})
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
				poolInfos, err := storage.GetReadyPoolInfos(ctx)
				require.NoError(t, err)
				require.Len(t, poolInfos, 1)
				require.Equal(t, uint32(1), poolInfos[0].Capacity)
			}

			var toSchedule []BaseDisk
			for attempt := 0; attempt < 3; attempt++ {
				// Retrying retirement must preserve the same reserved target.
				actual, err := retire()
				require.NoError(t, err)
				require.Len(t, actual, 1)
				require.Equal(t, info.BaseDiskID, actual[0].BaseDiskID)
				require.Equal(t, info.TargetBaseDiskID, actual[0].TargetBaseDiskID)
				require.Equal(t, info.SlotGeneration, actual[0].SlotGeneration)

				toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
				require.NoError(t, err)
				err = storage.OverlayDiskRebasing(ctx, info)
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
				retired, err := storage.IsBaseDiskRetired(ctx, idleDisks[0].ID)
				require.NoError(t, err)
				require.False(t, retired)
			}
			require.NoError(t, storage.CheckConsistency(ctx))

			var scheduledIDs []string
			for _, disk := range toSchedule {
				scheduledIDs = append(scheduledIDs, disk.ID)
				if testCase.useSource || testCase.useOwnSource {
					require.NotNil(t, disk.SrcDisk)
					require.Equal(t, idleDisks[0].ID, disk.SrcDisk.DiskId)
					require.Equal(t, "zone", disk.SrcDisk.ZoneId)
				} else {
					require.Nil(t, disk.SrcDisk,
						"legacy nil source must keep image-based replacement",
					)
				}
			}
			require.ElementsMatch(t, []string{info.TargetBaseDiskID}, scheduledIDs,
				"issue #6684: reserved rebase target must be schedulable exactly once",
			)

			// Positive controls must progress all the way through retirement,
			// not merely return a target from the scheduling query.
			for i := range toSchedule {
				toSchedule[i].CreateTaskID = "create_target"
			}
			require.NoError(t, storage.BaseDisksScheduled(ctx, toSchedule))
			for _, disk := range toSchedule {
				require.NoError(t, storage.BaseDiskCreated(ctx, disk))
			}
			require.NoError(t, storage.OverlayDiskRebasing(ctx, info))
			require.NoError(t, storage.OverlayDiskRebased(ctx, info))
			retired, err := storage.IsBaseDiskRetired(ctx, idleDisks[0].ID)
			require.NoError(t, err)
			require.True(t, retired)
			require.NoError(t, storage.CheckConsistency(ctx))
		})
	}
}

func TestStorageYDBOwnSourceRetirementRequiresHold(t *testing.T) {
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprintf("hold_%v", hold), func(t *testing.T) {
			ctx, cancel := context.WithCancel(newContext())
			defer cancel()
			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(ctx)

			config := makeDefaultConfig()
			config.HoldBaseDisksWithInflightDependents = &hold
			s := newStorageWithConfig(t, ctx, db, config, metrics.NewEmptyRegistry())
			require.NoError(t, s.ConfigurePool(
				ctx, "image", "zone", config.GetMaxActiveSlots(), 0,
			))
			baseDisks, err := s.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Len(t, baseDisks, 1)
			baseDisks[0].CreateTaskID = "create_source"
			require.NoError(t, s.BaseDisksScheduled(ctx, baseDisks))
			require.NoError(t, s.BaseDiskCreated(ctx, baseDisks[0]))

			overlay := &types.Disk{ZoneId: "zone", DiskId: "overlay"}
			source, err := s.AcquireBaseDiskSlot(ctx, "image", Slot{
				OverlayDisk: overlay,
			})
			require.NoError(t, err)
			require.NoError(t, s.ConfigurePool(ctx, "image", "zone", 0, 0))

			infos, err := s.RetireBaseDiskUsingBaseDiskAsSource(ctx, source.ID, 0)
			if !hold {
				require.ErrorContains(t, err, "HoldBaseDisksWithInflightDependents")
				require.False(t, errors.CanRetry(err))
				retired, err := s.IsBaseDiskRetired(ctx, source.ID)
				require.NoError(t, err)
				require.False(t, retired)
				toSchedule, err := s.TakeBaseDisksToSchedule(ctx)
				require.NoError(t, err)
				require.Empty(t, toSchedule)
				acquired, err := s.AcquireBaseDiskSlot(ctx, "image", Slot{
					OverlayDisk: overlay,
				})
				require.NoError(t, err)
				require.Equal(t, source.ID, acquired.ID)
				require.NoError(t, s.CheckConsistency(ctx))
				return
			}

			require.NoError(t, err)
			require.Len(t, infos, 1)
			replacements, err := s.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Len(t, replacements, 1)
			require.Equal(t, infos[0].TargetBaseDiskID, replacements[0].ID)
			require.NotNil(t, replacements[0].SrcDisk)
			require.Equal(t, source.ID, replacements[0].SrcDisk.DiskId)
			require.Equal(t, source.ZoneID, replacements[0].SrcDisk.ZoneId)
			replacements[0].CreateTaskID = "create_replacement"
			require.NoError(t, s.BaseDisksScheduled(ctx, replacements))

			// The new overlay acquires the creating replacement. Releasing the last
			// source slot must not delete the source before replacement creation ends.
			anotherOverlay := &types.Disk{ZoneId: "zone", DiskId: "another_overlay"}
			acquired, err := s.AcquireBaseDiskSlot(ctx, "image", Slot{
				OverlayDisk: anotherOverlay,
			})
			require.NoError(t, err)
			require.Equal(t, replacements[0].ID, acquired.ID)
			require.False(t, acquired.Ready)

			_, err = s.ReleaseBaseDiskSlot(ctx, overlay)
			require.NoError(t, err)
			require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, s, source))
			require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, s, replacements[0]))
			require.NoError(t, s.CheckConsistency(ctx))

			require.NoError(t, s.BaseDiskCreated(ctx, replacements[0]))
			require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, s, source))
			acquired, err = s.AcquireBaseDiskSlot(ctx, "image", Slot{
				OverlayDisk: anotherOverlay,
			})
			require.NoError(t, err)
			require.Equal(t, replacements[0].ID, acquired.ID)
			require.True(t, acquired.Ready)
			require.NoError(t, s.CheckConsistency(ctx))
		})
	}
}

func TestStorageYDBReleaseNonExistent(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	// Must add a tombstone slot to the database.
	baseDisk, err := storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
	require.Empty(t, baseDisk)
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, baseDisk))

	// Must see the tombstone slot => must not acquire a slot.
	baseDisk, err = storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.True(t, errors.IsSilent(err))
	require.ErrorContains(t, err, "already released")
	require.Empty(t, baseDisk)
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, baseDisk))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBCreateBaseDisksPool(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	defaultConfig := makeDefaultConfig()
	poolCap := defaultConfig.GetMaxBaseDisksInflight() * defaultConfig.GetMaxActiveSlots()
	enlargedPoolCap := 2*poolCap - 1

	overlayDisks := make([]*types.Disk, 0)
	for i := 0; i < int(enlargedPoolCap); i++ {
		overlayDisks = append(overlayDisks, &types.Disk{
			ZoneId: "zone",
			DiskId: fmt.Sprintf("overlay%v", i),
		})
	}
	baseDisks := make([]BaseDisk, 0)

	// There is no pool configured, no disks to create.
	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, toSchedule)

	err = storage.ConfigurePool(ctx, "image", "zone", poolCap, 0)
	require.NoError(t, err)

	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, int(defaultConfig.GetMaxBaseDisksInflight()), len(toSchedule))

	seenIDs := make([]string, 0)
	for _, disk := range toSchedule {
		seenIDs = append(seenIDs, disk.ID)
		baseDisks = append(baseDisks, disk)

		require.NotEmpty(t, disk.ID)
		require.Equal(t, "image", disk.ImageID)
		require.Equal(t, "zone", disk.ZoneID)
		// Note: we use image id as checkpoint id.
		require.Equal(t, "image", disk.CheckpointID)
		require.Empty(t, disk.CreateTaskID)
		require.False(t, disk.Ready)
	}

	// Check idempotency.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, baseDisks, toSchedule)

	// Base disks creation is not scheduled, so tell client to come back later.
	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisks[0]},
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	scheduled := baseDisks[0:2]
	for i := 0; i < len(scheduled); i++ {
		scheduled[i].CreateTaskID = "create"
	}

	err = storage.BaseDisksScheduled(ctx, scheduled)
	require.NoError(t, err)

	// First 2 disks are scheduled, but other 3 are not.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, baseDisks[2:5], toSchedule)

	// Acquire base disk should be successfull as we have disks that are
	// creating right now.
	baseDisk, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisks[0]},
	)
	require.NoError(t, err)
	require.Contains(t, seenIDs, baseDisk.ID)
	require.Equal(t, "image", baseDisk.ImageID)
	require.Equal(t, "zone", baseDisk.ZoneID)
	// Note: we use image id as checkpoint id.
	require.Equal(t, "image", baseDisk.CheckpointID)
	require.Equal(t, "create", baseDisk.CreateTaskID)
	require.False(t, baseDisk.Ready)

	// Check idempotency.
	actual, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisks[0]},
	)
	require.NoError(t, err)
	require.Equal(t, baseDisk, actual)

	poolInfos, err := storage.GetReadyPoolInfos(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(poolInfos))
	require.Equal(t, "image", poolInfos[0].ImageID)
	require.Equal(t, "zone", poolInfos[0].ZoneID)
	require.Equal(t, uint64(1), poolInfos[0].AcquiredUnits)
	require.Equal(t, uint64(499), poolInfos[0].FreeUnits)
	require.Equal(t, uint32(50), poolInfos[0].Capacity)
	require.Equal(t, uint64(0), poolInfos[0].ImageSize)
	require.NotZero(t, poolInfos[0].CreatedAt)

	disks, err := storage.GetIdleBaseDisks(
		ctx,
		poolInfos[0].ImageID,
		poolInfos[0].ZoneID,
		0,
		100,
	)
	require.NoError(t, err)
	require.Equal(t, 0, len(disks))

	for _, disk := range baseDisks[2:5] {
		err = storage.BaseDiskCreated(ctx, disk)
		require.NoError(t, err)
	}

	scheduled = baseDisks[2:5]
	for i := 0; i < len(scheduled); i++ {
		scheduled[i].CreateTaskID = "create"
	}

	disks, err = storage.GetIdleBaseDisks(
		ctx,
		poolInfos[0].ImageID,
		poolInfos[0].ZoneID,
		0,
		100,
	)
	require.NoError(t, err)
	require.Equal(t, 3, len(disks))
	require.Equal(t, baseDisks[2].ImageID, disks[0].ImageID)
	require.Equal(t, baseDisks[3].ImageID, disks[1].ImageID)
	require.Equal(t, baseDisks[4].ImageID, disks[2].ImageID)

	err = storage.BaseDisksScheduled(ctx, scheduled)
	require.NoError(t, err)

	// We acquired one slot.
	// New base disk should be created in order to replenish pool.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(toSchedule))
	seenIDs = append(seenIDs, toSchedule[0].ID)
	baseDisks = append(baseDisks, toSchedule...)
	err = storage.BaseDiskCreated(ctx, toSchedule[0])
	require.NoError(t, err)

	for _, disk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, disk)
		require.NoError(t, err)
	}

	// Nothing to create, pool is full.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, toSchedule)

	// Enlarge pool.
	err = storage.ConfigurePool(ctx, "image", "zone", enlargedPoolCap, 0)
	require.NoError(t, err)

	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, int(defaultConfig.GetMaxBaseDisksInflight()-1), len(toSchedule))
	for _, disk := range toSchedule {
		require.NotContains(t, seenIDs, disk.ID)
		seenIDs = append(seenIDs, disk.ID)

		require.NotEmpty(t, disk.ID)
		require.Equal(t, "image", disk.ImageID)
		require.Equal(t, "zone", disk.ZoneID)
		// Note: we use image id as checkpoint id.
		require.Equal(t, "image", disk.CheckpointID)
		require.Empty(t, disk.CreateTaskID)
		require.False(t, disk.Ready)
	}

	for _, disk := range toSchedule {
		err = storage.BaseDiskCreated(ctx, disk)
		require.NoError(t, err)
	}

	// Nothing to create, pool is full.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, toSchedule)

	// Drain pool.
	for _, overlayDisk := range overlayDisks {
		baseDisk, err := storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{OverlayDisk: overlayDisk},
		)
		require.NoError(t, err)
		require.Contains(t, seenIDs, baseDisk.ID)

		require.Equal(t, "image", baseDisk.ImageID)
		require.Equal(t, "zone", baseDisk.ZoneID)
		// Note: we use image id as checkpoint id.
		require.Equal(t, "image", baseDisk.CheckpointID)
		require.True(t, baseDisk.Ready)
	}

	// Check that pool is refilling.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, int(defaultConfig.GetMaxBaseDisksInflight()), len(toSchedule))

	for _, disk := range toSchedule {
		require.NotContains(t, seenIDs, disk.ID)
		seenIDs = append(seenIDs, disk.ID)

		require.NotEmpty(t, disk.ID)
		require.Equal(t, "image", disk.ImageID)
		require.Equal(t, "zone", disk.ZoneID)
		// Note: we use image id as checkpoint id.
		require.Equal(t, "image", disk.CheckpointID)
		require.Empty(t, disk.CreateTaskID)
		require.False(t, disk.Ready)
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBPoolReusage1(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	slot1 := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay1",
		},
	}
	slot2 := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay2",
		},
	}

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	actual, err := storage.AcquireBaseDiskSlot(ctx, "image", slot1)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))

	actual, err = storage.ReleaseBaseDiskSlot(ctx, slot1.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, actual))

	// Check idempotency.
	actual, err = storage.ReleaseBaseDiskSlot(ctx, slot1.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, actual))

	actual, err = storage.AcquireBaseDiskSlot(ctx, "image", slot2)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBPoolReusage2(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	overlayDisks := make([]*types.Disk, 0)
	for i := 0; i < int(makeDefaultConfig().GetMaxActiveSlots()+1); i++ {
		overlayDisks = append(overlayDisks, &types.Disk{
			ZoneId: "zone",
			DiskId: fmt.Sprintf("overlay%v", i),
		})
	}

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	// First, acquire all slots on base disk.
	for i := 0; i < int(makeDefaultConfig().GetMaxActiveSlots()); i++ {
		actual, err := storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{OverlayDisk: overlayDisks[i]},
		)
		require.NoError(t, err)
		require.Equal(
			t,
			normalizeBaseDisk(baseDisks[0]),
			normalizeBaseDisk(actual),
		)
	}

	// Release one slot.
	actual, err := storage.ReleaseBaseDiskSlot(ctx, overlayDisks[0])
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, actual))

	// Acquire slot for last overlay disk.
	actual, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisks[len(overlayDisks)-1]},
	)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(baseDisks[0]), normalizeBaseDisk(actual))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBDeletePool(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	// Should be no-op.
	err = storage.DeletePool(ctx, "image", "zone1")
	require.NoError(t, err)

	err = storage.ConfigurePool(ctx, "image", "zone1", 1, 0)
	require.NoError(t, err)

	err = storage.ConfigurePool(ctx, "image", "zone2", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))
	require.NotEqual(t, baseDisks[0].ZoneID, baseDisks[1].ZoneID)

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	var baseDiskFromZone1 BaseDisk
	if baseDisks[1].ZoneID == "zone1" {
		baseDiskFromZone1 = baseDisks[1]
	} else {
		baseDiskFromZone1 = baseDisks[0]
		require.Equal(t, "zone1", baseDisks[0].ZoneID)
	}

	err = storage.DeletePool(ctx, "image", "zone1")
	require.NoError(t, err)

	configured, err := storage.IsPoolConfigured(ctx, "image", "zone1")
	require.NoError(t, err)
	require.False(t, configured)

	configured, err = storage.IsPoolConfigured(ctx, "image", "zone2")
	require.NoError(t, err)
	require.True(t, configured)

	toDelete, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(toDelete))
	require.Equal(
		t,
		normalizeBaseDisk(baseDiskFromZone1),
		normalizeBaseDisk(toDelete[0]),
	)

	// Check idempotency.
	err = storage.DeletePool(ctx, "image", "zone1")
	require.NoError(t, err)

	toDelete, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(toDelete))
	require.Equal(
		t,
		normalizeBaseDisk(baseDiskFromZone1),
		normalizeBaseDisk(toDelete[0]),
	)

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(toSchedule))

	err = storage.BaseDiskCreated(ctx, baseDiskFromZone1)
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))

	// Should not affect anything.
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBImageDeleting(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		2*makeDefaultConfig().GetMaxActiveSlots(),
		0,
	)
	require.NoError(t, err)

	configured, err := storage.IsPoolConfigured(ctx, "image", "zone")
	require.NoError(t, err)
	require.True(t, configured)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	scheduled := []BaseDisk{baseDisks[0]}
	scheduled[0].CreateTaskID = "create"

	err = storage.BaseDisksScheduled(ctx, scheduled)
	require.NoError(t, err)

	actual, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(scheduled[0]), normalizeBaseDisk(actual))

	err = storage.ImageDeleting(ctx, "image")
	require.NoError(t, err)

	configured, err = storage.IsPoolConfigured(ctx, "image", "zone")
	require.NoError(t, err)
	require.False(t, configured)

	toDelete, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(toDelete))
	require.Equal(
		t,
		normalizeBaseDisk(baseDisks[1]),
		normalizeBaseDisk(toDelete[0]),
	)

	// Check idempotency.
	err = storage.ImageDeleting(ctx, "image")
	require.NoError(t, err)

	toDelete, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(toDelete))
	require.Equal(
		t,
		normalizeBaseDisk(baseDisks[1]),
		normalizeBaseDisk(toDelete[0]),
	)

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(toSchedule))

	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks[1])
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))

	// Should not affect anything.
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	// Acquired base disk should be deleted.
	actual, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, scheduled[0].ID, actual.ID)
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, actual))

	// Check idempotency.
	actual, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, scheduled[0].ID, actual.ID)
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, actual))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBBaseDisksDeleted(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		3*makeDefaultConfig().GetMaxActiveSlots(),
		0,
	)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, len(baseDisks))

	scheduled := []BaseDisk{baseDisks[0]}
	scheduled[0].CreateTaskID = "create"

	err = storage.BaseDisksScheduled(ctx, scheduled)
	require.NoError(t, err)

	actual, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(scheduled[0]), normalizeBaseDisk(actual))

	err = storage.ImageDeleting(ctx, "image")
	require.NoError(t, err)

	toDelete, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 2, len(toDelete))
	require.ElementsMatch(
		t,
		normalizeBaseDisks([]BaseDisk{baseDisks[1], baseDisks[2]}),
		normalizeBaseDisks(toDelete),
	)

	// Check idempotency.
	toDelete, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 2, len(toDelete))
	require.ElementsMatch(
		t,
		normalizeBaseDisks([]BaseDisk{baseDisks[1], baseDisks[2]}),
		normalizeBaseDisks(toDelete),
	)

	err = storage.BaseDisksDeleted(ctx, toDelete)
	require.NoError(t, err)

	toDelete, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Empty(t, toDelete)

	// Check idempotency.
	err = storage.BaseDisksDeleted(ctx, toDelete)
	require.NoError(t, err)

	toDelete, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Empty(t, toDelete)

	// Check that acquired disk is not deleted.
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks[1])
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))

	err = storage.BaseDiskCreated(ctx, baseDisks[2])
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))

	// Should not affect anything.
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBBaseDiskCreationFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	// There are no disks - nothing to do.
	err = storage.BaseDiskCreationFailed(ctx, BaseDisk{
		ID:      "id",
		ImageID: "image",
		ZoneID:  "zone",
	})
	require.NoError(t, err)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks1, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks1))

	err = storage.BaseDiskCreationFailed(ctx, baseDisks1[0])
	require.NoError(t, err)

	actual, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.Equal(
		t,
		normalizeBaseDisk(baseDisks1[0]),
		normalizeBaseDisk(actual[0]),
	)

	baseDisks2, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks2))
	require.NotEqual(t, baseDisks1[0].ID, baseDisks2[0].ID)

	// Check idempotency.
	err = storage.BaseDiskCreationFailed(ctx, baseDisks1[0])
	require.NoError(t, err)

	err = storage.BaseDisksScheduled(ctx, baseDisks2)
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks2[0])
	require.NoError(t, err)

	err = storage.BaseDiskCreationFailed(ctx, baseDisks2[0])
	require.NoError(t, err)

	// Check idempotency.
	err = storage.BaseDiskCreated(ctx, baseDisks2[0])
	require.NoError(t, err)

	// Check idempotency.
	actual, err = storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.Equal(
		t,
		normalizeBaseDisk(baseDisks1[0]),
		normalizeBaseDisk(actual[0]),
	)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBAcquireShouldUseBaseDiskAllocationUnits(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	// 4 TB.
	size := uint64(4 << 40)
	allottedUnits := computeAllottedUnitsBySize(&slot{
		overlayDiskKind: types.DiskKind_DISK_KIND_SSD,
		overlayDiskSize: size,
	})
	defaultConfig := makeDefaultConfig()
	units := uint64(defaultConfig.GetMaxBaseDiskUnits())
	slotCount := int(units / allottedUnits)
	if units%allottedUnits != 0 {
		// Floor the number.
		slotCount++
	}
	// Otherwise test is invalid.
	require.Less(t, slotCount, int(defaultConfig.GetMaxActiveSlots()))

	// Check that base disk is reused several times.
	for i := 0; i < 2; i++ {
		slots := make([]*Slot, 0)
		for j := 0; j < slotCount; j++ {
			slots = append(slots, &Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("overlay%v_%v", i, j),
				},
				OverlayDiskKind: types.DiskKind_DISK_KIND_SSD,
				OverlayDiskSize: size,
			})
		}

		for _, slot := range slots {
			if i == 0 {
				actual, err := storage.TakeBaseDisksToSchedule(ctx)
				require.NoError(t, err)
				require.Empty(t, actual)
			} else {
				actual, err := storage.TakeBaseDisksToSchedule(ctx)
				require.NoError(t, err)
				require.Equal(t, 1, len(actual))
				require.NotEqual(t, baseDisks[0].ID, actual[0].ID)
			}

			acquired, err := storage.AcquireBaseDiskSlot(ctx, "image", *slot)
			require.NoError(t, err)
			require.Equal(t, baseDisks[0].ID, acquired.ID)
		}

		actual, err := storage.TakeBaseDisksToSchedule(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, len(actual))
		require.NotEqual(t, baseDisks[0].ID, actual[0].ID)

		for _, slot := range slots {
			actual, err := storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
			require.NoError(t, err)
			require.Equal(t, baseDisks[0].ID, actual.ID)
		}
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

// Slots with ExpectedReadBandwidthMiBs are charged by bandwidth without
// oversubscription, and the charge is kept when they are rebased onto another
// base disk.
func TestStorageYDBAcquireWithExpectedReadBandwidthShouldChargeWithoutOversubscription(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	// Three base disk allocation units are needed to provide this bandwidth.
	baseDiskUnitMaxReadBandwidthMiBs :=
		(&performance_config.PerformanceConfig{}).GetBaseDiskUnitMaxReadBandwidthMiBs()
	expectedReadBandwidthMiBs := 2*baseDiskUnitMaxReadBandwidthMiBs + 1
	allottedUnits := uint64(3 * regularUnitsPerSSDUnit)

	defaultConfig := makeDefaultConfig()
	units := uint64(defaultConfig.GetMaxBaseDiskUnits())
	slotCount := int(common.DivideWithRoundingUp(units, allottedUnits))
	// Otherwise test is invalid: base disk should run out of units, not out of
	// slots.
	require.Less(t, slotCount, int(defaultConfig.GetMaxActiveSlots()))

	newSlots := func(idPrefix string) []*Slot {
		slots := make([]*Slot, 0)
		for j := 0; j < slotCount; j++ {
			slots = append(slots, &Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("%v%v", idPrefix, j),
				},
				// Should be ignored.
				OverlayDiskKind: types.DiskKind_DISK_KIND_HDD,
				OverlayDiskSize: 1 << 30,

				ExpectedReadBandwidthMiBs: expectedReadBandwidthMiBs,
			})
		}
		return slots
	}

	fillBaseDisk := func(baseDiskID string, slots []*Slot) {
		for _, slot := range slots {
			// Base disk still has free units.
			actual, err := storage.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Empty(t, actual)

			acquired, err := storage.AcquireBaseDiskSlot(ctx, "image", *slot)
			require.NoError(t, err)
			require.Equal(t, baseDiskID, acquired.ID)
		}
	}

	slots := newSlots("overlay")
	fillBaseDisk(baseDisks[0].ID, slots)

	// Base disk is full, another one should be scheduled.
	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.NotEqual(t, baseDisks[0].ID, actual[0].ID)

	target := actual[0]
	target.CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{target})
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, target)
	require.NoError(t, err)

	// Rebase all slots onto the target base disk: the bandwidth is stored in
	// the slot, so they should be charged the same way there.
	for _, slot := range slots {
		info := RebaseInfo{
			OverlayDisk:      slot.OverlayDisk,
			TargetBaseDiskID: target.ID,
		}

		err = storage.OverlayDiskRebasing(ctx, info)
		require.NoError(t, err)

		err = storage.OverlayDiskRebased(ctx, info)
		require.NoError(t, err)
	}

	// Source base disk is free again (and the target one is full).
	otherSlots := newSlots("other")
	fillBaseDisk(baseDisks[0].ID, otherSlots)

	// Both base disks are full, another one should be scheduled.
	actual, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.NotEqual(t, baseDisks[0].ID, actual[0].ID)
	require.NotEqual(t, target.ID, actual[0].ID)

	for _, slot := range append(slots, otherSlots...) {
		_, err := storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
		require.NoError(t, err)
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBCheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	// No slots at all.
	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "proxy-")
	require.NoError(t, err)

	// Note: the error message prints the whole slot, field names included,
	// so the ids should not be substrings of the field names.
	regularDisk := &types.Disk{ZoneId: "zone", DiskId: "regular-disk"}
	proxyDisk := &types.Disk{ZoneId: "zone", DiskId: "proxy-disk"}

	for _, disk := range []*types.Disk{regularDisk, proxyDisk} {
		_, err = storage.AcquireBaseDiskSlot(ctx, "image", Slot{
			OverlayDisk:     disk,
			OverlayDiskKind: types.DiskKind_DISK_KIND_SSD,
			OverlayDiskSize: 1 << 30,
		})
		require.NoError(t, err)
	}

	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "proxy-")
	require.ErrorContains(t, err, "proxy-disk")

	// Slots of other overlay disks are not checked.
	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "other-")
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, proxyDisk)
	require.NoError(t, err)

	// Released slot is kept as a tombstone, but it is released.
	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "proxy-")
	require.NoError(t, err)

	// Slot of the regular disk is still acquired.
	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "regular-")
	require.ErrorContains(t, err, "regular-disk")

	// Empty prefix (which would match any slot) is rejected.
	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "")
	require.ErrorContains(t, err, "should not be empty")

	_, err = storage.ReleaseBaseDiskSlot(ctx, regularDisk)
	require.NoError(t, err)

	err = storage.CheckBaseDiskSlotsReleasedByOverlayDiskIDPrefix(ctx, "regular-")
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRebaseOverlayDisk1(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(t, normalizeBaseDisks(baseDisks), normalizeBaseDisk(source))

	var target BaseDisk

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true

		if baseDisks[i].ID != source.ID {
			target = baseDisks[i]
		}
	}

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.NoError(t, err)

	// Wrong generation won't work.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
		SlotGeneration:   100500,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "wrong generation")

	// Check idempotency.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.NoError(t, err)

	// Wrong generation won't work.
	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
		SlotGeneration:   100500,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "wrong generation")

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.NoError(t, err)

	// Check idempotency.
	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
		SlotGeneration:   100500,
	})
	require.NoError(t, err)

	// Check idempotency.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.NoError(t, err)

	actual, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(target), normalizeBaseDisk(actual))

	actual, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(target), normalizeBaseDisk(actual))

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRebaseOverlayDisk2(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
		err = storage.BaseDiskCreated(ctx, baseDisks[i])
		require.NoError(t, err)
	}

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(t, normalizeBaseDisks(baseDisks), normalizeBaseDisk(source))

	var target BaseDisk
	for _, baseDisk := range baseDisks {
		if baseDisk.ID != source.ID {
			target = baseDisk
		}
	}

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.NoError(t, err)

	// Release slot before rebase is finished.
	actual, err := storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
	require.Equal(t, normalizeBaseDisk(source), normalizeBaseDisk(actual))

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRelocateOverlayDisk(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"other",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(t, normalizeBaseDisks(baseDisks), normalizeBaseDisk(source))

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
	}

	var baseDisksInOtherZoneIds []string
	for _, baseDisk := range baseDisks {
		if baseDisk.ZoneID == "other" {
			baseDisksInOtherZoneIds = append(baseDisksInOtherZoneIds, baseDisk.ID)
		}
	}

	relocateInfo, err := relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInOtherZoneIds, relocateInfo.TargetBaseDiskID)

	// Check idempotency.
	relocateInfo, err = relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInOtherZoneIds, relocateInfo.TargetBaseDiskID)

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	// Check idempotency.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRelocateOverlayDiskWithoutPool(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(t, normalizeBaseDisks(baseDisks), normalizeBaseDisk(source))

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
	}

	relocateInfo, err := relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.EqualValues(t, relocateInfo, RebaseInfo{})
}

func TestStorageYDBRebaseOverlayDiskDuringRelocating(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"other",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(t, normalizeBaseDisks(baseDisks), normalizeBaseDisk(source))

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
	}

	var targetBaseDiskID string
	var baseDisksInOtherZoneIDs []string
	for _, baseDisk := range baseDisks {
		if baseDisk.ZoneID == "other" {
			baseDisksInOtherZoneIDs = append(baseDisksInOtherZoneIDs, baseDisk.ID)
		} else if baseDisk.ID != source.ID {
			targetBaseDiskID = baseDisk.ID
		}
	}

	relocateInfo, err := relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInOtherZoneIDs, relocateInfo.TargetBaseDiskID)

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: targetBaseDiskID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "wrong generation")

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: targetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "another rebase or relocate is in progress for slot")

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetiringOverlayDiskDuringRelocating(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"other",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(
		t,
		normalizeBaseDisks(baseDisks),
		normalizeBaseDisk(source),
	)

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
	}

	var baseDisksInOtherZoneIDs []string
	for _, baseDisk := range baseDisks {
		if baseDisk.ZoneID == "other" {
			baseDisksInOtherZoneIDs = append(baseDisksInOtherZoneIDs, baseDisk.ID)
		}
	}

	relocateInfo, err := relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInOtherZoneIDs, relocateInfo.TargetBaseDiskID)

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	_, err = storage.RetireBaseDisk(
		ctx,
		relocateInfo.TargetBaseDiskID,
		nil, // srcDisk
		0,   // useImageSize
	)
	require.NoError(t, err)

	// Should be idempotent.
	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRelocatingOverlayDiskAfterRelocatingToAnotherZone(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"other",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"another",
		makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 6, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(
		t,
		normalizeBaseDisks(baseDisks),
		normalizeBaseDisk(source),
	)

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true
	}

	var baseDisksInOtherZoneIds []string
	var baseDisksInAnotherZoneIds []string
	for _, baseDisk := range baseDisks {
		if baseDisk.ZoneID == "other" {
			baseDisksInOtherZoneIds = append(baseDisksInOtherZoneIds, baseDisk.ID)
		} else if baseDisk.ZoneID == "another" {
			baseDisksInAnotherZoneIds = append(baseDisksInAnotherZoneIds, baseDisk.ID)
		}
	}

	relocateInfo, err := relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"other",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInOtherZoneIds, relocateInfo.TargetBaseDiskID)

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)
	outdatedRelocateInfo := relocateInfo

	relocateInfo, err = relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"another",
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	relocateInfo, err = relocateOverlayDisk(
		ctx,
		db,
		storage,
		slot.OverlayDisk,
		"another",
	)
	require.NoError(t, err)
	require.Contains(t, baseDisksInAnotherZoneIds, relocateInfo.TargetBaseDiskID)

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      outdatedRelocateInfo.OverlayDisk,
		TargetZoneID:     outdatedRelocateInfo.TargetZoneID,
		TargetBaseDiskID: outdatedRelocateInfo.TargetBaseDiskID,
		SlotGeneration:   outdatedRelocateInfo.SlotGeneration,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.ErrorContains(t, err, "wrong generation")

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.OverlayDiskRebased(ctx, RebaseInfo{
		OverlayDisk:      relocateInfo.OverlayDisk,
		TargetZoneID:     relocateInfo.TargetZoneID,
		TargetBaseDiskID: relocateInfo.TargetBaseDiskID,
		SlotGeneration:   relocateInfo.SlotGeneration,
	})
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBAbortOverlayDiskRebasing(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		2*makeDefaultConfig().GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	source, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)
	require.Contains(
		t,
		normalizeBaseDisks(baseDisks),
		normalizeBaseDisk(source),
	)

	var target BaseDisk
	var anotherTarget BaseDisk

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].Ready = true

		if baseDisks[i].ID == source.ID {
			continue
		}

		if len(target.ID) == 0 {
			target = baseDisks[i]
		} else {
			anotherTarget = baseDisks[i]
		}
	}

	for _, baseDisk := range baseDisks {
		if baseDisk.ID != target.ID {
			err = storage.BaseDiskCreated(ctx, baseDisk)
			require.NoError(t, err)
		}
	}

	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	// Rebasing to another target is forbidden.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: anotherTarget.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = storage.BaseDiskCreationFailed(ctx, target)
	require.NoError(t, err)

	// Current rebase is aborted.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: target.ID,
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	// Another rebase is permitted to go.
	err = storage.OverlayDiskRebasing(ctx, RebaseInfo{
		OverlayDisk:      slot.OverlayDisk,
		TargetBaseDiskID: anotherTarget.ID,
	})
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetireBaseDisks(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	baseDiskCount := 6

	slots := make([]Slot, 0)
	defaultConfig := makeDefaultConfig()
	maxActiveSlots := int(defaultConfig.GetMaxActiveSlots())
	for i := 0; i < baseDiskCount*(maxActiveSlots-1); i++ {
		slots = append(slots, Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: fmt.Sprintf("overlay%v", i),
			},
		})
	}

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		"unexisting",
		nil, // srcDisk
		0,   // useImageSize
	)
	require.NoError(t, err)
	require.Empty(t, rebaseInfos)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		uint32(baseDiskCount)*defaultConfig.GetMaxActiveSlots(),
		0,
	)
	require.NoError(t, err)

	oldBaseDisks := make([]BaseDisk, 0)

	for {
		actual, err := storage.TakeBaseDisksToSchedule(ctx)
		require.NoError(t, err)

		for i := 0; i < len(actual); i++ {
			actual[i].CreateTaskID = "create"
		}

		err = storage.BaseDisksScheduled(ctx, actual)
		require.NoError(t, err)

		for _, disk := range actual {
			err = storage.BaseDiskCreated(ctx, disk)
			require.NoError(t, err)

			oldBaseDisks = append(oldBaseDisks, disk)
		}

		actual, err = storage.TakeBaseDisksToSchedule(ctx)
		require.NoError(t, err)

		if len(actual) == 0 {
			break
		}
	}
	require.Equal(t, baseDiskCount, len(oldBaseDisks))

	baseDiskIDs := make(map[string]string)
	for _, slot := range slots {
		baseDisk, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
		require.NoError(t, err)
		require.NotEmpty(t, baseDisk.ID)

		baseDiskIDs[slot.OverlayDisk.DiskId] = baseDisk.ID
	}

	newBaseDisks := make([]BaseDisk, 0)

	for _, baseDisk := range oldBaseDisks {
		rebaseInfos, err := storage.RetireBaseDisk(
			ctx,
			baseDisk.ID,
			nil, // srcDisk
			0,   // useImageSize
		)
		require.NoError(t, err)
		require.NotEmpty(t, rebaseInfos)

		for _, info := range rebaseInfos {
			id, ok := baseDiskIDs[info.OverlayDisk.DiskId]
			require.True(t, ok)
			require.NotEqual(t, id, info.TargetBaseDiskID)

			baseDiskIDs[info.OverlayDisk.DiskId] = info.TargetBaseDiskID
		}

		// Check idempotency.
		actual, err := storage.RetireBaseDisk(
			ctx,
			baseDisk.ID,
			nil, // srcDisk
			0,   // useImageSize
		)
		require.NoError(t, err)
		require.ElementsMatch(t, rebaseInfos, actual)

		retired, err := storage.IsBaseDiskRetired(ctx, baseDisk.ID)
		require.NoError(t, err)
		require.False(t, retired)

		toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
		require.NoError(t, err)

		for i := 0; i < len(toSchedule); i++ {
			toSchedule[i].CreateTaskID = "create"
			require.NotContains(
				t,
				normalizeBaseDisks(oldBaseDisks),
				normalizeBaseDisk(toSchedule[i]),
			)
		}

		err = storage.BaseDisksScheduled(ctx, toSchedule)
		require.NoError(t, err)

		for i := 0; i < len(toSchedule); i++ {
			err = storage.BaseDiskCreated(ctx, toSchedule[i])
			require.NoError(t, err)

			toSchedule[i].Ready = true
			newBaseDisks = append(newBaseDisks, toSchedule[i])
		}

		for _, info := range rebaseInfos {
			err := storage.OverlayDiskRebasing(ctx, info)
			require.NoError(t, err)

			err = storage.OverlayDiskRebased(ctx, info)
			require.NoError(t, err)
		}
	}

	for _, disk := range oldBaseDisks {
		retired, err := storage.IsBaseDiskRetired(ctx, disk.ID)
		require.NoError(t, err)
		require.True(t, retired)
	}

	toDelete, err := storage.GetBaseDisksToDelete(ctx, 100500)
	require.NoError(t, err)
	require.ElementsMatch(
		t,
		normalizeBaseDisks(oldBaseDisks),
		normalizeBaseDisks(toDelete),
	)

	for _, slot := range slots {
		baseDisk, err := storage.AcquireBaseDiskSlot(ctx, "image", slot)
		require.NoError(t, err)
		require.NotEmpty(t, baseDisk.ID)
		require.Contains(
			t,
			normalizeBaseDisks(newBaseDisks),
			normalizeBaseDisk(baseDisk),
		)

		id, ok := baseDiskIDs[slot.OverlayDisk.DiskId]
		require.True(t, ok)
		require.Equal(t, id, baseDisk.ID)
	}

	for _, slot := range slots {
		_, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
		require.NoError(t, err)
	}

	for _, disk := range newBaseDisks {
		retired, err := storage.IsBaseDiskRetired(ctx, disk.ID)
		require.NoError(t, err)
		require.False(t, retired)
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBBaseDiskShouldNotBeFreeAfterRetireStarted(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	slot1 := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay1",
		},
	}
	slot2 := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay2",
		},
	}
	slot3 := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay3",
		},
	}

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	baseDisks[0].CreateTaskID = "create"

	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	for _, disk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, disk)
		require.NoError(t, err)
	}

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, toSchedule)

	// Prevents base disk from deleting via retire.
	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot1)
	require.NoError(t, err)

	// Prevents base disk from deleting after releasing |slot1|.
	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot2)
	require.NoError(t, err)

	_, err = storage.RetireBaseDisk(
		ctx,
		baseDisks[0].ID,
		nil, // srcDisk
		0,   // useImageSize
	)
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot3)
	require.Error(t, err)
	// Check that there are no free slots (on base disks).
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	_, err = storage.ReleaseBaseDiskSlot(ctx, slot1.OverlayDisk)
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot3)
	require.Error(t, err)
	// Check that there are no free slots (on base disks).
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBCreatePoolOnDemand(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 0, 0)
	require.NoError(t, err)

	configured, err := storage.IsPoolConfigured(ctx, "image", "zone")
	require.NoError(t, err)
	require.True(t, configured)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(baseDisks))

	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	configured, err = storage.IsPoolConfigured(ctx, "image", "zone")
	require.NoError(t, err)
	require.True(t, configured)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBCreatePoolWithImageSize(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	maxActiveSlots := uint32(640)
	maxBaseDisksInflight := uint32(1)
	maxBaseDiskUnits := uint32(640)
	config := &pools_config.PoolsConfig{
		MaxActiveSlots:       &maxActiveSlots,
		MaxBaseDisksInflight: &maxBaseDisksInflight,
		MaxBaseDiskUnits:     &maxBaseDiskUnits,
	}
	storage := newStorageWithConfig(t, ctx, db, config, metrics.NewEmptyRegistry())

	imageSize := uint64(10)
	err = storage.ConfigurePool(ctx, "image", "zone", 1, imageSize)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, baseDiskUnitSize, baseDisks[0].Size)

	// Check idempotency.
	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, baseDiskUnitSize, baseDisks[0].Size)

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	for i := 0; i < int(30); i++ {
		_, err = storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("overlay%v", i),
				},
			},
		)
		require.NoError(t, err)
	}

	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "last",
			},
		},
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

}

func TestStorageYDBCreatePoolWithImageSizeAndAdjustBaseDiskSizeToMinBaseDiskUnits(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	maxActiveSlots := uint32(640)
	maxBaseDisksInflight := uint32(1)
	maxBaseDiskUnits := uint32(640)
	adjustBaseDiskSizeToMinBaseDiskUnits := true
	config := &pools_config.PoolsConfig{
		MaxActiveSlots:       &maxActiveSlots,
		MaxBaseDisksInflight: &maxBaseDisksInflight,
		MaxBaseDiskUnits:     &maxBaseDiskUnits,

		AdjustBaseDiskSizeToMinBaseDiskUnits: &adjustBaseDiskSizeToMinBaseDiskUnits,
	}
	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	imageSize := uint64(10)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, imageSize)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, 6*baseDiskUnitSize, baseDisks[0].Size)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBCreatePoolWithLargerImageSize(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	maxActiveSlots := uint32(640)
	maxBaseDisksInflight := uint32(1)
	maxBaseDiskUnits := uint32(640)
	config := &pools_config.PoolsConfig{
		MaxActiveSlots:       &maxActiveSlots,
		MaxBaseDisksInflight: &maxBaseDisksInflight,
		MaxBaseDiskUnits:     &maxBaseDiskUnits,
	}
	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	imageSize := uint64(7 * baseDiskUnitSize)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, imageSize)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, 7*baseDiskUnitSize, baseDisks[0].Size)
	require.Equal(t, uint64(70), baseDisks[0].Units)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetireBaseDiskForPoolWithImageSize(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	imageSize := uint64(10)
	err = storage.ConfigurePool(ctx, "image", "zone", 1, imageSize)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, baseDiskUnitSize, baseDisks[0].Size)

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(actual))

	imageSize = uint64(192 << 30)
	err = storage.ConfigurePool(ctx, "image", "zone", 1, imageSize)
	require.NoError(t, err)

	_, err = storage.RetireBaseDisk(
		ctx,
		baseDisks[0].ID,
		nil, // srcDisk
		0,   // useImageSize
	)
	require.NoError(t, err)

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, imageSize, baseDisks[0].Size)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetireBaseDiskForDeletedPool(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, uint64(0), baseDisks[0].Size)

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(actual))

	for i := 0; i < 2; i++ {
		_, err = storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("disk%v", i),
				},
			},
		)
		require.NoError(t, err)
	}

	err = storage.DeletePool(ctx, "image", "zone")
	require.NoError(t, err)

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		baseDisks[0].ID,
		&types.Disk{
			ZoneId: baseDisks[0].ZoneID,
			DiskId: baseDisks[0].ID,
		},
		0, // useImageSize
	)
	require.NoError(t, err)

	require.Equal(t, 2, len(rebaseInfos))
	require.Equal(
		t,
		rebaseInfos[0].TargetBaseDiskID,
		rebaseInfos[1].TargetBaseDiskID,
	)

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, uint64(0), baseDisks[0].Size)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetireBaseDiskForDeletedPoolUsingImageSize(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, uint64(0), baseDisks[0].Size)

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, len(actual))

	for i := 0; i < 2; i++ {
		_, err = storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("disk%v", i),
				},
			},
		)
		require.NoError(t, err)
	}

	err = storage.DeletePool(ctx, "image", "zone")
	require.NoError(t, err)

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		baseDisks[0].ID,
		&types.Disk{
			ZoneId: baseDisks[0].ZoneID,
			DiskId: baseDisks[0].ID,
		},
		1, // useImageSize
	)
	require.NoError(t, err)

	require.Equal(t, 2, len(rebaseInfos))
	require.Equal(
		t,
		rebaseInfos[0].TargetBaseDiskID,
		rebaseInfos[1].TargetBaseDiskID,
	)

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.Equal(t, baseDiskUnitSize, baseDisks[0].Size)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBReleasingOneSlotShouldNotIncreaseSizeOfPoolIfBaseDiskIsStillUnfree(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "small1",
			},
		},
	)
	require.NoError(t, err)

	// Large overlay disk should be able to occupy whole base disk.
	size := uint64(32 << 40)
	allottedUnits := computeAllottedUnitsBySize(&slot{
		overlayDiskKind: types.DiskKind_DISK_KIND_SSD,
		overlayDiskSize: size,
	})
	// Otherwise test is invalid.
	require.Greater(
		t,
		allottedUnits,
		uint64(makeDefaultConfig().GetMaxBaseDiskUnits()),
	)

	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "large",
			},
			OverlayDiskKind: types.DiskKind_DISK_KIND_SSD,
			OverlayDiskSize: size,
		},
	)
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "small2",
			},
		},
	)
	// Pool is full.
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))

	_, err = storage.ReleaseBaseDiskSlot(
		ctx,
		&types.Disk{
			ZoneId: "zone",
			DiskId: "small1",
		},
	)
	require.NoError(t, err)

	// Check that pool is growing.
	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.NotEqual(t, baseDisks[0].ID, actual[0].ID)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBReleaseSlotOnDeletedBaseDisk(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	slot := Slot{
		OverlayDisk: &types.Disk{
			ZoneId: "zone",
			DiskId: "overlay",
		},
	}

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(ctx, "image", slot)
	require.NoError(t, err)

	err = storage.DeletePool(ctx, "image", "zone")
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	err = storage.BaseDisksDeleted(ctx, baseDisks)
	require.NoError(t, err)

	err = storage.ClearDeletedBaseDisks(ctx, time.Now(), 1)
	require.NoError(t, err)

	// Check idempotency.
	_, err = storage.ReleaseBaseDiskSlot(ctx, slot.OverlayDisk)
	require.NoError(t, err)
}

func TestStorageYDBShouldSurviveBaseDisksInflightOverlimit(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	maxActiveSlots := uint32(1)
	maxBaseDisksInflight := uint32(2)
	maxBaseDiskUnits := uint32(1)
	config := &pools_config.PoolsConfig{
		MaxActiveSlots:       &maxActiveSlots,
		MaxBaseDisksInflight: &maxBaseDisksInflight,
		MaxBaseDiskUnits:     &maxBaseDiskUnits,
	}
	storage := newStorageWithConfig(t, ctx, db, config, metrics.NewEmptyRegistry())

	err = storage.ConfigurePool(ctx, "image", "zone", 2, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	for i := 0; i < len(baseDisks); i++ {
		baseDisks[i].CreateTaskID = "create"
	}
	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	*config.MaxBaseDisksInflight = uint32(1)
	storage, err = NewStorage(
		config,
		&performance_config.PerformanceConfig{},
		db,
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	err = storage.ConfigurePool(ctx, "image", "zone", 10, 0)
	require.NoError(t, err)

	baseDisks, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, baseDisks)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBDeletePoolWhenRetiringIsInFlight(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		2*makeDefaultConfig().GetMaxActiveSlots(),
		0,
	)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(baseDisks))

	baseDisks[0].CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{baseDisks[0]})
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, baseDisks[0])
	require.NoError(t, err)

	_, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "disk",
			},
		},
	)
	require.NoError(t, err)

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		baseDisks[0].ID,
		&types.Disk{
			ZoneId: baseDisks[0].ZoneID,
			DiskId: baseDisks[0].ID,
		},
		0, // useImageSize
	)
	require.NoError(t, err)
	require.Equal(t, 1, len(rebaseInfos))

	targetBaseDiskID := rebaseInfos[0].TargetBaseDiskID
	// None of known base disks should be chosen as target for rebasing.
	require.NotEqual(t, baseDisks[0].ID, targetBaseDiskID)
	require.NotEqual(t, baseDisks[1].ID, targetBaseDiskID)

	err = storage.DeletePool(ctx, "image", "zone")
	require.NoError(t, err)

	// Check that target base disk is still has status 'scheduling'.
	actual, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(actual))
	require.Equal(t, targetBaseDiskID, actual[0].ID)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBBaseDisksShouldHavePrefix(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	prefix := "prefix"
	config := &pools_config.PoolsConfig{
		BaseDiskIdPrefix: &prefix,
	}
	storage := newStorageWithConfig(t, ctx, db, config, metrics.NewEmptyRegistry())

	err = storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))
	require.True(t, strings.HasPrefix(baseDisks[0].ID, prefix))
}

func TestStorageYDBGetIdleBaseDisksEmpty(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	idleDisks, err := storage.GetIdleBaseDisks(ctx, "image", "zone", time.Hour, 100)
	require.NoError(t, err)
	require.Empty(t, idleDisks)
}

////////////////////////////////////////////////////////////////////////////////

// Creates pool with one ready base disk, acquires slot for |overlayDisk| on it
// and retires it using itself as a source for the replacement base disk.
// Returns retired base disk and replacement base disk (which is not scheduled
// yet).
func retireBaseDiskWithReplacement(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	overlayDisk *types.Disk,
	deletePoolBeforeRetire bool,
) (BaseDisk, BaseDisk) {

	err := storage.ConfigurePool(ctx, "image", "zone", 1, 0)
	require.NoError(t, err)

	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(baseDisks))

	source := baseDisks[0]
	source.CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{source})
	require.NoError(t, err)
	err = storage.BaseDiskCreated(ctx, source)
	require.NoError(t, err)

	acquired, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisk},
	)
	require.NoError(t, err)
	require.Equal(t, source.ID, acquired.ID)

	if deletePoolBeforeRetire {
		err = storage.DeletePool(ctx, "image", "zone")
		require.NoError(t, err)
	}

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		source.ID,
		&types.Disk{
			ZoneId: source.ZoneID,
			DiskId: source.ID,
		},
		0, // useImageSize
	)
	require.NoError(t, err)
	require.Equal(t, 1, len(rebaseInfos))
	require.Equal(t, source.ID, rebaseInfos[0].BaseDiskID)
	require.NotEqual(t, source.ID, rebaseInfos[0].TargetBaseDiskID)

	scheduling, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)

	var replacement BaseDisk
	for _, disk := range scheduling {
		if disk.ID == rebaseInfos[0].TargetBaseDiskID {
			replacement = disk
			break
		}
	}
	require.Equal(t, rebaseInfos[0].TargetBaseDiskID, replacement.ID)
	require.NotNil(t, replacement.SrcDisk)
	require.Equal(t, source.ID, replacement.SrcDisk.DiskId)

	return source, replacement
}

func TestStorageYDBRetiredBaseDiskShouldNotBeDeletedWhileReplacementIsCreating(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	source, replacement := retireBaseDiskWithReplacement(
		t,
		ctx,
		storage,
		overlayDisk,
		false, // deletePoolBeforeRetire
	)

	// Overlay disk is deleted while replacement base disk is still being
	// created from the retired base disk.
	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)

	// Retired base disk has neither active units nor pool, but it must stay
	// alive until replacement is created, otherwise transfer to replacement
	// would fail.
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	retired, err := storage.IsBaseDiskRetired(ctx, source.ID)
	require.NoError(t, err)
	require.False(t, retired)

	replacement.CreateTaskID = "create_replacement"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{replacement})
	require.NoError(t, err)

	// Still creating.
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	err = storage.BaseDiskCreated(ctx, replacement)
	require.NoError(t, err)

	// Replacement is ready, retired base disk is deletable now.
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	retired, err = storage.IsBaseDiskRetired(ctx, source.ID)
	require.NoError(t, err)
	require.True(t, retired)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetiredBaseDiskShouldBeDeletedAfterReplacementCreationFailed(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	source, replacement := retireBaseDiskWithReplacement(
		t,
		ctx,
		storage,
		overlayDisk,
		false, // deletePoolBeforeRetire
	)

	replacement.CreateTaskID = "create_replacement"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{replacement})
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)

	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.BaseDiskCreationFailed(ctx, replacement)
	require.NoError(t, err)

	// Hold is released on failure as well.
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetiredBaseDiskShouldBeDeletedAfterReplacementDeletedBeforeCreation(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	// Pool is deleted, so replacement base disk does not belong to pool and
	// becomes deletable as soon as it has no active units, even if it has not
	// been scheduled for creation yet.
	source, replacement := retireBaseDiskWithReplacement(
		t,
		ctx,
		storage,
		overlayDisk,
		true, // deletePoolBeforeRetire
	)

	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)

	// Replacement is deleted before creation, so it releases hold on source
	// within the same transition and both become deletable.
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	retired, err := storage.IsBaseDiskRetired(ctx, source.ID)
	require.NoError(t, err)
	require.True(t, retired)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

// Chains of holds are forbidden: base disk that is still being created from
// |source| (and therefore holds it) can't be used as a source for its own
// replacement.
func TestStorageYDBShouldNotUseCreatingBaseDiskAsSource(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	storage := newStorage(t, ctx, db)

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	source, replacement := retireBaseDiskWithReplacement(
		t,
		ctx,
		storage,
		overlayDisk,
		false, // deletePoolBeforeRetire
	)

	replacement.CreateTaskID = "create_replacement"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{replacement})
	require.NoError(t, err)

	// Overlay disk can acquire slot on base disk that is still being created.
	overlayDisk2 := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk2",
	}

	acquired, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisk2},
	)
	require.NoError(t, err)
	require.Equal(t, replacement.ID, acquired.ID)

	// Retiring |replacement| requires a replacement for |overlayDisk2|, and
	// |replacement| is not ready, so it can't be used as a source for it.
	_, err = storage.RetireBaseDisk(
		ctx,
		replacement.ID,
		&types.Disk{
			ZoneId: replacement.ZoneID,
			DiskId: replacement.ID,
		},
		0, // useImageSize
	)
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))
	require.ErrorContains(
		t,
		err,
		"can't be used as a source for replacement base disks: it is not ready",
	)
	require.ErrorContains(t, err, replacement.ID)

	// The explicit own-source mode also rejects creating sources.
	_, err = storage.RetireBaseDiskUsingBaseDiskAsSource(ctx, replacement.ID, 0)
	require.Error(t, err)
	require.False(t, errors.CanRetry(err))
	require.ErrorContains(t, err,
		"can't be used as a source for replacement base disks: it is not ready",
	)
	require.ErrorContains(t, err, replacement.ID)

	// Nothing has changed: |source| is still held by |replacement|.
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	retired, err := storage.IsBaseDiskRetired(ctx, replacement.ID)
	require.NoError(t, err)
	require.False(t, retired)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk2)
	require.NoError(t, err)

	// |source| has no active units, but it is still held.
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.BaseDiskCreated(ctx, replacement)
	require.NoError(t, err)

	// |replacement| is ready, so |source| is released.
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// Ready base disk can be used as a source for its own replacement.
	overlayDisk3 := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk3",
	}

	acquired, err = storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisk3},
	)
	require.NoError(t, err)
	require.Equal(t, replacement.ID, acquired.ID)

	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		replacement.ID,
		&types.Disk{
			ZoneId: replacement.ZoneID,
			DiskId: replacement.ID,
		},
		0, // useImageSize
	)
	require.NoError(t, err)
	require.Equal(t, 1, len(rebaseInfos))
	require.Equal(t, replacement.ID, rebaseInfos[0].BaseDiskID)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

// TODO: remove after deployment of this version is finished.
func TestStorageYDBRetiredBaseDiskShouldBeDeletedWhenHoldIsDisabled(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	// First stage of rollout: counters are only decremented, base disks are
	// not held.
	config := makeDefaultConfig()
	holdBaseDisksWithInflightDependents := false
	config.HoldBaseDisksWithInflightDependents = &holdBaseDisksWithInflightDependents

	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "disk",
	}

	source, replacement := retireBaseDiskWithReplacement(
		t,
		ctx,
		storage,
		overlayDisk,
		false, // deletePoolBeforeRetire
	)

	replacement.CreateTaskID = "create_replacement"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{replacement})
	require.NoError(t, err)

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)

	// Legacy behaviour: source is deleted as soon as its last slot is released.
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// Decrement of never incremented counter is harmless.
	err = storage.BaseDiskCreated(ctx, replacement)
	require.NoError(t, err)

	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, replacement))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

////////////////////////////////////////////////////////////////////////////////

// Creates a pool with capacity of |baseDiskCount| base disks and makes all of
// them ready. Returns these base disks.
// |baseDiskCount| should not exceed MaxBaseDisksInflight, otherwise base disks
// are not scheduled all at once.
func createPoolWithReadyBaseDisks(
	t *testing.T,
	ctx context.Context,
	storage Storage,
	config *pools_config.PoolsConfig,
	baseDiskCount uint32,
) []BaseDisk {

	err := storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		baseDiskCount*config.GetMaxActiveSlots(),
		0, // imageSize
	)
	require.NoError(t, err)

	// Pool is empty, so base disks should be created from the image.
	baseDisks, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, baseDisks, int(baseDiskCount))

	for i := range baseDisks {
		require.Nil(t, baseDisks[i].SrcDisk)
		baseDisks[i].CreateTaskID = "create"
	}

	err = storage.BaseDisksScheduled(ctx, baseDisks)
	require.NoError(t, err)

	for _, baseDisk := range baseDisks {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	return baseDisks
}

func TestStorageYDBShouldUseReadyBaseDiskAsSrcWhenScheduling(t *testing.T) {
	for _, testCase := range []struct {
		name                                string
		useReadyBaseDiskAsSrc               bool
		holdBaseDisksWithInflightDependents bool
		expectSrcDisk                       bool
	}{
		{
			name:                                "disabled",
			useReadyBaseDiskAsSrc:               false,
			holdBaseDisksWithInflightDependents: true,
			expectSrcDisk:                       false,
		},
		{
			name:                                "enabled",
			useReadyBaseDiskAsSrc:               true,
			holdBaseDisksWithInflightDependents: true,
			expectSrcDisk:                       true,
		},
		{
			// Source base disks can't be held from deletion, so new base
			// disks should still be created from the image.
			name:                                "enabled_without_hold",
			useReadyBaseDiskAsSrc:               true,
			holdBaseDisksWithInflightDependents: false,
			expectSrcDisk:                       false,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(newContext())
			defer cancel()

			db, err := newYDB(ctx)
			require.NoError(t, err)
			defer db.Close(ctx)

			config := makeDefaultConfig()
			config.UseReadyBaseDiskAsSrc = &testCase.useReadyBaseDiskAsSrc
			config.HoldBaseDisksWithInflightDependents =
				&testCase.holdBaseDisksWithInflightDependents

			storage := newStorageWithConfig(
				t,
				ctx,
				db,
				config,
				metrics.NewEmptyRegistry(),
			)

			readyBaseDisks := createPoolWithReadyBaseDisks(
				t,
				ctx,
				storage,
				config,
				1, // baseDiskCount
			)
			source := readyBaseDisks[0]

			// Pool is full, nothing to schedule.
			toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Empty(t, toSchedule)

			// Acquire one slot, so that pool needs one more base disk.
			overlayDisk := &types.Disk{
				ZoneId: "zone",
				DiskId: "overlay",
			}

			acquired, err := storage.AcquireBaseDiskSlot(
				ctx,
				"image",
				Slot{OverlayDisk: overlayDisk},
			)
			require.NoError(t, err)
			require.Equal(t, source.ID, acquired.ID)

			toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Len(t, toSchedule, 1)

			newBaseDisk := toSchedule[0]
			require.NotEqual(t, source.ID, newBaseDisk.ID)
			require.Equal(t, "image", newBaseDisk.ImageID)
			require.Equal(t, "zone", newBaseDisk.ZoneID)
			require.Equal(t, "image", newBaseDisk.CheckpointID)
			require.False(t, newBaseDisk.Ready)

			if !testCase.expectSrcDisk {
				require.Nil(t, newBaseDisk.SrcDisk)

				err = storage.CheckConsistency(ctx)
				require.NoError(t, err)
				return
			}

			require.NotNil(t, newBaseDisk.SrcDisk)
			require.Equal(t, source.ID, newBaseDisk.SrcDisk.DiskId)
			require.Equal(t, source.ZoneID, newBaseDisk.SrcDisk.ZoneId)
			// Note: we use image id as checkpoint id.
			require.Equal(t, "image", newBaseDisk.SrcDiskCheckpointID)

			// Source base disk should be held by the new base disk (see
			// inflightDependents), consistency check verifies the counter.
			err = storage.CheckConsistency(ctx)
			require.NoError(t, err)

			// Check idempotency.
			toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
			require.NoError(t, err)
			require.Len(t, toSchedule, 1)
			require.Equal(t, newBaseDisk.ID, toSchedule[0].ID)
			require.NotNil(t, toSchedule[0].SrcDisk)
			require.Equal(t, source.ID, toSchedule[0].SrcDisk.DiskId)

			newBaseDisk.CreateTaskID = "create_new"
			err = storage.BaseDisksScheduled(ctx, []BaseDisk{newBaseDisk})
			require.NoError(t, err)

			// Retire the source: its only slot is rebased to the new base
			// disk, which is suitable for rebasing even though it is still
			// being created.
			rebaseInfos, err := storage.RetireBaseDisk(
				ctx,
				source.ID,
				nil, // srcDisk
				0,   // useImageSize
			)
			require.NoError(t, err)
			require.Len(t, rebaseInfos, 1)
			require.Equal(t, source.ID, rebaseInfos[0].BaseDiskID)
			require.Equal(t, newBaseDisk.ID, rebaseInfos[0].TargetBaseDiskID)

			// Releasing the last slot of the retired source must not delete
			// it while the new base disk is still being created from it.
			_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
			require.NoError(t, err)
			require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

			err = storage.CheckConsistency(ctx)
			require.NoError(t, err)

			// Hold is released as soon as the new base disk is created.
			err = storage.BaseDiskCreated(ctx, newBaseDisk)
			require.NoError(t, err)
			require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))
			require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, newBaseDisk))

			err = storage.CheckConsistency(ctx)
			require.NoError(t, err)
		})
	}
}

func TestStorageYDBShouldReleaseSrcBaseDiskWhenCreationFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	config := makeDefaultConfig()
	useReadyBaseDiskAsSrc := true
	config.UseReadyBaseDiskAsSrc = &useReadyBaseDiskAsSrc

	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	readyBaseDisks := createPoolWithReadyBaseDisks(
		t,
		ctx,
		storage,
		config,
		1, // baseDiskCount
	)
	source := readyBaseDisks[0]

	overlayDisk := &types.Disk{
		ZoneId: "zone",
		DiskId: "overlay",
	}

	acquired, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlayDisk},
	)
	require.NoError(t, err)
	require.Equal(t, source.ID, acquired.ID)

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, toSchedule, 1)

	newBaseDisk := toSchedule[0]
	require.NotNil(t, newBaseDisk.SrcDisk)
	require.Equal(t, source.ID, newBaseDisk.SrcDisk.DiskId)

	newBaseDisk.CreateTaskID = "create_new"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{newBaseDisk})
	require.NoError(t, err)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// Retire the source and release its only slot, so that the only thing
	// that keeps it from deletion is the base disk being created from it.
	rebaseInfos, err := storage.RetireBaseDisk(
		ctx,
		source.ID,
		nil, // srcDisk
		0,   // useImageSize
	)
	require.NoError(t, err)
	require.Len(t, rebaseInfos, 1)
	require.Equal(t, newBaseDisk.ID, rebaseInfos[0].TargetBaseDiskID)

	_, err = storage.ReleaseBaseDiskSlot(ctx, overlayDisk)
	require.NoError(t, err)
	require.False(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// Failed base disk gets deleted itself and releases its source, which has
	// nothing to hold it anymore.
	err = storage.BaseDiskCreationFailed(ctx, newBaseDisk)
	require.NoError(t, err)
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, newBaseDisk))
	require.True(t, baseDiskShouldBeDeletedSoon(t, ctx, storage, source))

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// There are no ready base disks left in the pool, so it is refilled from
	// the image.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, toSchedule, 1)
	require.NotEqual(t, newBaseDisk.ID, toSchedule[0].ID)
	require.Nil(t, toSchedule[0].SrcDisk)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBShouldNotUseCreatingBaseDiskAsSrcWhenScheduling(
	t *testing.T,
) {

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	config := makeDefaultConfig()
	useReadyBaseDiskAsSrc := true
	config.UseReadyBaseDiskAsSrc = &useReadyBaseDiskAsSrc

	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		config.GetMaxActiveSlots(),
		0, // imageSize
	)
	require.NoError(t, err)

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, toSchedule, 1)
	require.Nil(t, toSchedule[0].SrcDisk)

	// Base disk is being created, but is not ready yet.
	creating := toSchedule[0]
	creating.CreateTaskID = "create"
	err = storage.BaseDisksScheduled(ctx, []BaseDisk{creating})
	require.NoError(t, err)

	// Overlay disk can acquire slot on base disk that is still being created.
	acquired, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{
			OverlayDisk: &types.Disk{
				ZoneId: "zone",
				DiskId: "overlay",
			},
		},
	)
	require.NoError(t, err)
	require.Equal(t, creating.ID, acquired.ID)

	// Pool needs one more base disk, but the only base disk of the pool is
	// not ready, so it can't be used as a source: its data and checkpoint
	// don't exist yet.
	toSchedule, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, toSchedule, 1)
	require.NotEqual(t, creating.ID, toSchedule[0].ID)
	require.Nil(t, toSchedule[0].SrcDisk)

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBShouldSpreadNewBaseDisksOverSrcBaseDisks(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	config := makeDefaultConfig()
	useReadyBaseDiskAsSrc := true
	config.UseReadyBaseDiskAsSrc = &useReadyBaseDiskAsSrc

	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)

	readyBaseDisks := createPoolWithReadyBaseDisks(
		t,
		ctx,
		storage,
		config,
		3, // baseDiskCount
	)

	readyBaseDiskIDs := make([]string, 0, len(readyBaseDisks))
	for _, baseDisk := range readyBaseDisks {
		readyBaseDiskIDs = append(readyBaseDiskIDs, baseDisk.ID)
	}

	// Acquire enough slots to make the pool want two more base disks.
	slotsToAcquire := config.GetMaxActiveSlots() + 1
	for i := uint32(0); i < slotsToAcquire; i++ {
		_, err = storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{
				OverlayDisk: &types.Disk{
					ZoneId: "zone",
					DiskId: fmt.Sprintf("overlay%v", i),
				},
			},
		)
		require.NoError(t, err)
	}

	toSchedule, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, toSchedule, 2)

	srcDiskIDs := make([]string, 0, len(toSchedule))
	for _, baseDisk := range toSchedule {
		require.NotNil(t, baseDisk.SrcDisk)
		require.Equal(t, "zone", baseDisk.SrcDisk.ZoneId)
		require.Contains(t, readyBaseDiskIDs, baseDisk.SrcDisk.DiskId)
		require.NotContains(t, srcDiskIDs, baseDisk.SrcDisk.DiskId)

		srcDiskIDs = append(srcDiskIDs, baseDisk.SrcDisk.DiskId)
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)

	// Each source is held by exactly one new base disk; it is released as soon
	// as the dependent is created.
	for i := range toSchedule {
		toSchedule[i].CreateTaskID = "create_new"
	}

	err = storage.BaseDisksScheduled(ctx, toSchedule)
	require.NoError(t, err)

	for _, baseDisk := range toSchedule {
		err = storage.BaseDiskCreated(ctx, baseDisk)
		require.NoError(t, err)
	}

	err = storage.CheckConsistency(ctx)
	require.NoError(t, err)
}

func TestStorageYDBRetireNeedsReplacementInDeletedPool(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	// Keep both bases alive after pool deletion. The fuller base needs
	// two replacements for its slots, but only one ready slot is free.
	config := makeDefaultConfig()
	maxActiveSlots := uint32(2)
	config.MaxActiveSlots = &maxActiveSlots
	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	).(*storageYDB)
	createPoolWithReadyBaseDisks(t, ctx, storage, config, 2)

	overlaysByBase := make(map[string][]*types.Disk)
	for i := 0; i < 3; i++ {
		overlay := &types.Disk{
			ZoneId: "zone",
			DiskId: fmt.Sprintf("overlay%d", i),
		}
		disk, err := storage.AcquireBaseDiskSlot(
			ctx,
			"image",
			Slot{OverlayDisk: overlay},
		)
		require.NoError(t, err)
		slots := overlaysByBase[disk.ID]
		overlaysByBase[disk.ID] = append(slots, overlay)
	}
	require.Len(t, overlaysByBase, 2)

	var sourceID, targetID string
	for id, overlays := range overlaysByBase {
		if len(overlays) == 2 {
			sourceID = id
		} else {
			targetID = id
		}
	}
	require.NotEmpty(t, sourceID)
	require.NotEmpty(t, targetID)
	require.NoError(t, storage.DeletePool(ctx, "image", "zone"))

	// Reject the entire plan when the ready slot covers only one overlay.
	infos, err := storage.RetireBaseDisk(ctx, sourceID, nil, 0)
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, "pool config")
	require.Empty(t, infos)

	var sources, scheduling []baseDisk
	err = db.Execute(
		ctx,
		func(
			ctx context.Context,
			session *persistence.Session,
		) (err error) {

			sources, err = storage.findBaseDisks(
				ctx,
				session,
				[]string{sourceID},
			)
			if err != nil {
				return err
			}

			scheduling, err = storage.getBaseDisksScheduling(
				ctx,
				session,
			)
			return err
		},
	)
	require.NoError(t, err)
	require.Len(t, sources, 1)
	require.False(t, sources[0].retiring)
	require.Empty(t, scheduling)

	// A new retire can use the ready slot once only one overlay remains.
	overlays := overlaysByBase[sourceID]
	_, err = storage.ReleaseBaseDiskSlot(ctx, overlays[0])
	require.NoError(t, err)
	infos, err = storage.RetireBaseDisk(ctx, sourceID, nil, 0)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.Equal(t, targetID, infos[0].TargetBaseDiskID)
	require.Equal(t, overlays[1].DiskId, infos[0].OverlayDisk.DiskId)
	require.NoError(t, storage.OverlayDiskRebasing(ctx, infos[0]))
	require.NoError(t, storage.OverlayDiskRebased(ctx, infos[0]))

	retired, err := storage.IsBaseDiskRetired(ctx, sourceID)
	require.NoError(t, err)
	require.True(t, retired)
	require.NoError(t, storage.CheckConsistency(ctx))
}

func TestStorageYDBSchedulesReservedReplacementAtZeroCapacity(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()

	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	// Leave an ordinary pool disk in scheduling without slot reservations.
	config := makeDefaultConfig()
	storage := newStorageWithConfig(
		t,
		ctx,
		db,
		config,
		metrics.NewEmptyRegistry(),
	)
	bases := createPoolWithReadyBaseDisks(t, ctx, storage, config, 1)
	err = storage.ConfigurePool(
		ctx,
		"image",
		"zone",
		config.GetMaxActiveSlots()+1,
		0,
	)
	require.NoError(t, err)
	prefill, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, prefill, 1)
	require.Nil(t, prefill[0].SrcDisk)

	// Retirement reserves a slot on a separate replacement from the image.
	overlay := &types.Disk{ZoneId: "zone", DiskId: "overlay"}
	source, err := storage.AcquireBaseDiskSlot(
		ctx,
		"image",
		Slot{OverlayDisk: overlay},
	)
	require.NoError(t, err)
	require.Equal(t, bases[0].ID, source.ID)
	infos, err := storage.RetireBaseDisk(ctx, source.ID, nil, 0)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	replacementID := infos[0].TargetBaseDiskID
	require.NotEqual(t, prefill[0].ID, replacementID)

	scheduled, err := storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, scheduled, 2)
	require.ElementsMatch(
		t,
		[]string{prefill[0].ID, replacementID},
		[]string{scheduled[0].ID, scheduled[1].ID},
	)

	// A ConfigurePool request can arrive after the retirement plan commits.
	require.NoError(t, storage.ConfigurePool(ctx, "image", "zone", 0, 0))
	scheduled, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Len(t, scheduled, 1)
	require.Equal(t, replacementID, scheduled[0].ID)
	require.Nil(t, scheduled[0].SrcDisk)

	poolInfos, err := storage.GetReadyPoolInfos(ctx)
	require.NoError(t, err)
	require.Len(t, poolInfos, 1)
	require.Zero(t, poolInfos[0].Capacity)

	// Image-based creation still requires a configured pool.
	require.NoError(t, storage.DeletePool(ctx, "image", "zone"))
	scheduled, err = storage.TakeBaseDisksToSchedule(ctx)
	require.NoError(t, err)
	require.Empty(t, scheduled)
}
