package disks

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gofrs/uuid"
	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	pools_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/config"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

type recoveryExecution struct {
	tasks.ExecutionContext
	saved     []byte
	task      *restoreDisksTask
	interrupt bool
}

func (e *recoveryExecution) GetTaskID() string {
	return "recovery-integration"
}

func (e *recoveryExecution) SaveState(ctx context.Context) error {
	data, err := e.task.Save()
	if err != nil {
		return err
	}

	e.saved = data
	if e.interrupt && e.task.state.LastDiskId != "" {
		return fmt.Errorf("simulated worker restart")
	}

	return ctx.Err()
}

func recoveryStores(
	t *testing.T,
	ctx context.Context,
) (
	*persistence.YDBClient,
	resources.Storage,
) {

	endpoint := "localhost:" + os.Getenv("DISK_MANAGER_RECIPE_YDB_PORT")
	database, rootPath := "/Root", "disk_manager"
	db, err := persistence.NewYDBClient(
		ctx,
		&persistence_config.PersistenceConfig{
			Endpoint: &endpoint,
			Database: &database,
			RootPath: &rootPath,
		},
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)
	prefix := t.Name()
	folders := []string{
		prefix + "/disks",
		prefix + "/images",
		prefix + "/snapshots",
		prefix + "/filesystems",
		prefix + "/filesystem_snapshots",
		prefix + "/placement_groups",
	}

	require.NoError(
		t,
		resources.CreateYDBTables(
			ctx,
			folders[0],
			folders[1],
			folders[2],
			folders[3],
			folders[4],
			folders[5],
			db,
			false,
			false, // backupEnabled
		),
	)
	storage, err := resources.NewStorage(
		folders[0],
		folders[1],
		folders[2],
		folders[3],
		folders[4],
		folders[5],
		db,
		time.Minute,
		false,
		nil,
	)
	require.NoError(t, err)
	return db, storage
}

func recoveryFactory(t *testing.T, ctx context.Context) nbs.Factory {
	cert := os.Getenv("DISK_MANAGER_RECIPE_ROOT_CERTS_FILE")
	factory, err := nbs.NewFactory(
		ctx,
		&nc.ClientConfig{
			RootCertsFile: &cert,
			Zones: map[string]*nc.Zone{
				"cell-a": {
					Endpoints: []string{
						"localhost:" + os.Getenv(
							"DISK_MANAGER_RECIPE_NBS_PORT",
						),
					},
				},
				"cell-b": {
					Endpoints: []string{
						"localhost:" + os.Getenv(
							"DISK_MANAGER_RECIPE_NBS2_PORT",
						),
					},
				},
			},
		},
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil,
	)
	require.NoError(t, err)
	return factory
}

func TestRestoreDisksFromNBSIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(recoveryContext(), 2*time.Minute)
	defer cancel()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	factory := recoveryFactory(t, ctx)
	client, err := factory.GetClient(ctx, "cell-a")
	require.NoError(t, err)
	other, err := factory.GetClient(ctx, "cell-b")
	require.NoError(t, err)
	base := "restore-base-" + uuid.Must(uuid.NewV4()).String()
	orphan := "restore-base-" + uuid.Must(uuid.NewV4()).String()
	proxy := "restore-proxy-" + t.Name()
	image := "image-" + t.Name()
	empty := "a-empty-" + t.Name()
	overlay := "b-overlay-" + t.Name()
	overlay2 := "c-overlay-" + t.Name()
	otherID := "other-" + t.Name()
	for _, id := range []string{base, orphan, proxy, empty, overlay, overlay2} {
		defer client.DeleteSync(recoveryContext(), id)
	}

	defer other.DeleteSync(recoveryContext(), otherID)
	create := func(c nbs.Client, id string, baseID string) {
		require.NoError(
			t,
			c.Create(
				ctx,
				nbs.CreateDiskParams{
					ID:          id,
					BlockSize:   4096,
					BlocksCount: 8192,
					Kind:        types.DiskKind_DISK_KIND_SSD,
					CloudID:     "cloud",
					FolderID:    "folder",
					BaseDiskID:  baseID,
					BaseDiskCheckpointID: func() string {
						if baseID != "" {
							return image
						}

						return ""
					}(),
				},
			),
		)
	}

	create(client, base, "")
	create(client, orphan, "")
	create(client, proxy, "")
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       base,
				CheckpointID: image,
			},
		),
	)
	create(client, overlay, base)
	create(client, overlay2, base)
	create(client, empty, "")
	create(other, otherID, "")
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       empty,
				CheckpointID: "old-normal",
			},
		),
	)
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       overlay,
				CheckpointID: "old-overlay",
			},
		),
	)
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       proxy,
				CheckpointID: "keep-service-checkpoint",
			},
		),
	)

	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       orphan,
				CheckpointID: "keep-orphan-checkpoint",
			},
		),
	)

	// Metadata may already have been recovered before pool tables are restored.
	failed, err := storage.InsertMissingReadyDisks(
		ctx,
		[]resources.DiskMeta{
			{
				ID:                   overlay2,
				ZoneID:               "cell-a",
				SrcImageID:           image,
				BaseDiskID:           base,
				BaseDiskCheckpointID: image,
				CreatedAt:            time.Now(),
			},
		},
	)
	require.NoError(t, err)
	require.Empty(t, failed)
	pools := &recordedPoolWrites{Storage: recoveryPools(t, ctx, db)}

	diskWrites := &recordedDiskWrites{Storage: storage}

	task := &restoreDisksTask{
		poolStorage:    pools,
		storage:        diskWrites,
		nbsFactory:     factory,
		basePrefix:     "restore-base-",
		proxyPrefix:    "restore-proxy-",
		batchSize:      1,
		concurrency:    2,
		requestTimeout: 30 * time.Second,
		request: &protos.RestoreDisksRequest{
			CellId: "cell-a",
		},
		state: &protos.RestoreDisksTaskState{},
	}

	exec := &recoveryExecution{
		task:      task,
		interrupt: true,
	}

	require.ErrorContains(t, task.Run(ctx, exec), "simulated worker restart")
	// Cancellation retains restored disk metadata.
	require.NoError(t, task.Cancel(ctx, exec))
	meta, err := storage.GetDiskMeta(ctx, empty)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, "ssd", meta.Kind)
	require.Equal(t, "cloud", meta.CloudID)
	// Restore state in a fresh task, as a worker does after a restart.
	data, err := proto.Marshal(task.request)
	require.NoError(t, err)
	resumed := *task
	require.NoError(t, resumed.Load(data, exec.saved))
	exec = &recoveryExecution{task: &resumed}

	require.NoError(t, resumed.Run(ctx, exec))
	require.Empty(t, resumed.state.FailedDiskIds)
	for _, size := range diskWrites.batchSizes {
		require.LessOrEqual(t, size, 1)
	}

	require.Empty(t, resumed.state.UnresolvedBaseDiskIds)
	require.Equal(t, []int{2}, pools.batchSizes)
	require.NoError(t, task.poolStorage.CheckConsistency(ctx))
	for _, id := range []string{overlay, overlay2} {
		meta, err = storage.GetDiskMeta(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, image, meta.SrcImageID)
		require.Equal(t, base, meta.BaseDiskID)
		require.Equal(t, image, meta.BaseDiskCheckpointID)
		require.Equal(t, "cell-a", meta.ZoneID)
		require.False(t, meta.CreatedAt.IsZero())
		require.Empty(t, meta.CreateTaskID)
		checkpoints, err := client.GetCheckpoints(ctx, id)
		require.NoError(t, err)
		require.Empty(t, checkpoints)
	}

	for _, id := range []string{base, orphan, proxy, otherID} {
		meta, err = storage.GetDiskMeta(ctx, id)
		require.NoError(t, err)
		require.Nil(t, meta)
	}

	checkpoints, err := client.GetCheckpoints(ctx, base)
	require.NoError(t, err)
	require.Contains(t, checkpoints, image)
	checkpoints, err = client.GetCheckpoints(ctx, proxy)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "keep-service-checkpoint")
	checkpoints, err = client.GetCheckpoints(ctx, orphan)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "keep-orphan-checkpoint")

	// A fresh restoration run skips existing rows and preserves their
	// checkpoints.
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID: empty, CheckpointID: "created-after-recovery",
			},
		),
	)
	resumed.state = &protos.RestoreDisksTaskState{}

	require.NoError(t, resumed.Run(ctx, exec))
	checkpoints, err = client.GetCheckpoints(ctx, empty)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "created-after-recovery")
	// Existing metadata still participates in slot reconstruction on replay.
	require.NoError(t, task.poolStorage.CheckConsistency(ctx))
	for _, id := range []string{overlay, overlay2} {
		_, err = task.poolStorage.ReleaseBaseDiskSlot(
			ctx,
			&types.Disk{DiskId: id, ZoneId: "cell-a"},
		)
		require.NoError(t, err)
	}

	deleting, err := task.poolStorage.GetBaseDisksToDelete(ctx, 10)
	require.NoError(t, err)
	require.Len(t, deleting, 1)
	require.Equal(t, base, deleting[0].ID)
	require.NoError(t, task.poolStorage.CheckConsistency(ctx))
	// New empty creation and alteration use normal task code after recovery.
	newID := "new-empty-" + t.Name()
	defer client.DeleteSync(recoveryContext(), newID)
	createTask := &createEmptyDiskTask{
		storage:    storage,
		nbsFactory: factory,
		params: &protos.CreateDiskParams{
			Disk: &types.Disk{
				DiskId: newID,
				ZoneId: "cell-a",
			},
			BlockSize:   4096,
			BlocksCount: 1024,
			Kind:        types.DiskKind_DISK_KIND_SSD,
		},
		state: &protos.CreateEmptyDiskTaskState{SelectedCellId: "cell-a"},
	}

	require.NoError(t, createTask.Run(ctx, exec))
	alterTask := &alterDiskTask{
		nbsFactory: factory,
		request: &protos.AlterDiskRequest{
			Disk: &types.Disk{
				DiskId: overlay2,
				ZoneId: "cell-a",
			},
			CloudId:  "new-cloud",
			FolderId: "new-folder",
		},
	}

	require.NoError(t, alterTask.Run(ctx, exec))
	description, err := client.Describe(ctx, overlay2)
	require.NoError(t, err)
	require.Equal(t, "new-folder", description.FolderID)
}

type recordedRecoveryStorage struct {
	resources.Storage
	calls int
}

func (s *recordedRecoveryStorage) InsertMissingReadyDisks(
	ctx context.Context,
	disks []resources.DiskMeta,
) ([]resources.DiskRestoreFailure, error) {

	s.calls++
	return s.Storage.InsertMissingReadyDisks(ctx, disks)
}

func TestRestoreDisksBatchFailureIntegration(t *testing.T) {
	ctx := recoveryContext()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	failed, err := storage.InsertMissingReadyDisks(
		ctx,
		[]resources.DiskMeta{
			{ID: "bad", ZoneID: "cell-b"},
		},
	)

	require.NoError(t, err)
	require.Empty(t, failed)
	recorded := &recordedRecoveryStorage{Storage: storage}

	task := &restoreDisksTask{
		poolStorage:    recoveryPools(t, ctx, db),
		storage:        recorded,
		requestTimeout: 30 * time.Second,
		request: &protos.RestoreDisksRequest{
			CellId: "cell-a",
		},
		state: &protos.RestoreDisksTaskState{},
	}

	require.NoError(
		t,
		task.insertDiskMetadataBatch(
			ctx,
			[]resources.DiskMeta{
				{
					ID:     "good-a",
					ZoneID: "cell-a",
				},
				{
					ID:     "bad",
					ZoneID: "cell-a",
				},
				{
					ID:     "good-b",
					ZoneID: "cell-a",
				},
			},
		),
	)
	require.Equal(t, 1, recorded.calls)
	require.EqualValues(t, 2, task.state.Restored)
	require.Equal(t, []string{"bad"}, task.state.FailedDiskIds)
	for _, id := range []string{"good-a", "good-b"} {
		meta, err := storage.GetDiskMeta(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, meta)
	}

	// A different cell is reported without failing the transaction.
	failed, err = storage.InsertMissingReadyDisks(
		ctx,
		[]resources.DiskMeta{
			{ID: "good-a", ZoneID: "cell-b"},
		},
	)

	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.Equal(t, "good-a", failed[0].DiskID)
	require.ErrorContains(t, failed[0].Error, "already belongs to cell")
	meta, err := storage.GetDiskMeta(ctx, "good-a")
	require.NoError(t, err)
	require.Equal(t, "cell-a", meta.ZoneID)
	// Replay cannot revert a deletion back to ready.
	_, err = storage.DeleteDisk(ctx, "good-a", "delete", time.Now())
	require.NoError(t, err)
	failed, err = storage.InsertMissingReadyDisks(
		ctx,
		[]resources.DiskMeta{
			{ID: "good-a", ZoneID: "cell-a"},
		},
	)

	require.NoError(t, err)
	require.Empty(t, failed)
	_, err = storage.CreateDisk(
		ctx,
		resources.DiskMeta{
			ID:     "good-a",
			ZoneID: "cell-a",
		},
	)
	require.Error(t, err)
}

func recoveryContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(
			logging.InfoLevel,
		),
	)
}

type checkpointFailureClient struct {
	nbs.Client
	bad string
}

func (c *checkpointFailureClient) GetCheckpoints(
	ctx context.Context,
	id string,
) ([]string, error) {

	if id == c.bad {
		return nil, fmt.Errorf("checkpoint listing failed")
	}

	return c.Client.GetCheckpoints(ctx, id)
}

type checkpointFailureFactory struct {
	nbs.Factory
	client nbs.Client
}

func (f *checkpointFailureFactory) GetClient(
	context.Context,
	string,
) (nbs.Client, error) {

	return f.client, nil
}

func TestRestoreDisksCheckpointFailureIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(recoveryContext(), time.Minute)
	defer cancel()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	factory := recoveryFactory(t, ctx)
	client, err := factory.GetClient(ctx, "cell-a")
	require.NoError(t, err)
	good, bad := "good-"+t.Name(), "bad-"+t.Name()
	for _, id := range []string{good, bad} {
		require.NoError(
			t,
			client.Create(
				ctx,
				nbs.CreateDiskParams{
					ID:          id,
					BlockSize:   4096,
					BlocksCount: 1024,
					Kind:        types.DiskKind_DISK_KIND_SSD,
				},
			),
		)
		defer client.DeleteSync(recoveryContext(), id)
	}

	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       bad,
				CheckpointID: "keep-on-error",
			},
		),
	)
	task := &restoreDisksTask{
		poolStorage: recoveryPools(t, ctx, db),
		storage:     storage,
		nbsFactory: &checkpointFailureFactory{
			Factory: factory,
			client: &checkpointFailureClient{
				Client: client,
				bad:    bad,
			},
		},
		batchSize:      10,
		concurrency:    2,
		requestTimeout: 30 * time.Second,
		basePrefix:     "base-",
		proxyPrefix:    "proxy-",
		request: &protos.RestoreDisksRequest{
			CellId: "cell-a",
		},
		state: &protos.RestoreDisksTaskState{},
	}

	require.NoError(
		t,
		task.Run(ctx, &recoveryExecution{task: task}),
	)
	require.Equal(t, []string{bad}, task.state.FailedDiskIds)
	meta, err := storage.GetDiskMeta(ctx, bad)
	require.NoError(t, err)
	require.Nil(t, meta)
	meta, err = storage.GetDiskMeta(ctx, good)
	require.NoError(t, err)
	require.NotNil(t, meta)
	checkpoints, err := client.GetCheckpoints(ctx, bad)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "keep-on-error")
	// A newly scheduled task retries missing rows and skips restored disks.
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       good,
				CheckpointID: "created-after-recovery",
			},
		),
	)
	task.nbsFactory.(*checkpointFailureFactory).
		client.(*checkpointFailureClient).bad = ""
	task.state = &protos.RestoreDisksTaskState{}

	require.NoError(
		t,
		task.Run(ctx, &recoveryExecution{task: task}),
	)
	require.Empty(t, task.state.FailedDiskIds)
	require.EqualValues(t, 1, task.state.Restored)
	meta, err = storage.GetDiskMeta(ctx, bad)
	require.NoError(t, err)
	require.NotNil(t, meta)
	checkpoints, err = client.GetCheckpoints(ctx, good)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "created-after-recovery")

}

type recordedDiskWrites struct {
	resources.Storage
	batchSizes []int
}

func (s *recordedDiskWrites) InsertMissingReadyDisks(
	ctx context.Context,
	disks []resources.DiskMeta,
) ([]resources.DiskRestoreFailure, error) {

	s.batchSizes = append(s.batchSizes, len(disks))
	return s.Storage.InsertMissingReadyDisks(ctx, disks)
}

func TestRestoreDisksWithoutServicePrefixesIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(recoveryContext(), time.Minute)
	defer cancel()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	factory := recoveryFactory(t, ctx)
	client, err := factory.GetClient(ctx, "cell-a")
	require.NoError(t, err)
	base := "legacy-system-" + t.Name()
	proxy := "legacy-proxy-" + t.Name()
	user := "user-" + t.Name()
	for _, id := range []string{base, proxy, user} {
		defer client.DeleteSync(recoveryContext(), id)
	}

	require.NoError(
		t,
		client.Create(
			ctx,
			nbs.CreateDiskParams{
				ID:          base,
				BlockSize:   4096,
				BlocksCount: 1024,
				Kind:        types.DiskKind_DISK_KIND_SSD,
				IsSystem:    true,
			},
		),
	)
	require.NoError(
		t,
		client.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       base,
				CheckpointID: "image",
			},
		),
	)
	require.NoError(
		t,
		client.Create(
			ctx,
			nbs.CreateDiskParams{
				ID:                   user,
				BlockSize:            4096,
				BlocksCount:          1024,
				Kind:                 types.DiskKind_DISK_KIND_SSD,
				BaseDiskID:           base,
				BaseDiskCheckpointID: "image",
			},
		),
	)
	created, err := client.CreateProxyOverlayDisk(ctx, proxy, base, "image")
	require.NoError(t, err)
	require.True(t, created)
	params, err := client.Describe(ctx, proxy)
	require.NoError(t, err)
	require.True(t, params.IsSystem)
	task := &restoreDisksTask{
		poolStorage:    recoveryPools(t, ctx, db),
		storage:        storage,
		nbsFactory:     factory,
		basePrefix:     "base-",
		proxyPrefix:    "proxy-",
		batchSize:      1,
		concurrency:    2,
		requestTimeout: 30 * time.Second,
		request: &protos.RestoreDisksRequest{
			CellId: "cell-a",
		},
		state: &protos.RestoreDisksTaskState{},
	}

	require.NoError(
		t,
		task.Run(ctx, &recoveryExecution{task: task}),
	)
	require.Empty(t, task.state.FailedDiskIds)
	for _, id := range []string{base, proxy} {
		meta, err := storage.GetDiskMeta(ctx, id)
		require.NoError(t, err)
		require.Nil(t, meta)
	}

	meta, err := storage.GetDiskMeta(ctx, user)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, "image", meta.SrcImageID)
	checkpoints, err := client.GetCheckpoints(ctx, base)
	require.NoError(t, err)
	require.Contains(t, checkpoints, "image")
	require.Contains(t, task.state.UnresolvedBaseDiskIds, base)
	// Unresolved dependencies must be reconciled before slot releases resume.
	require.NoError(t, task.poolStorage.CheckConsistency(ctx))

}

type recoveryDescribeFailureClient struct {
	nbs.Client
	bad string
}

func (c *recoveryDescribeFailureClient) Describe(
	ctx context.Context,
	id string,
) (nbs.DiskParams, error) {

	if id == c.bad {
		return nbs.DiskParams{}, fmt.Errorf("Describe unavailable")
	}

	return c.Client.Describe(ctx, id)
}

func TestRecoveryPreservesUUIDBaseCheckpoints(t *testing.T) {
	ctx := recoveryContext()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	factory := recoveryFactory(t, ctx)
	client, err := factory.GetClient(ctx, "cell-a")
	require.NoError(t, err)

	for _, prefix := range []string{"", "base-"} {
		t.Run(
			prefix,
			func(t *testing.T) {
				baseID := prefix + "a43bc534-1a91-4ab8-97fe-96d61de9a904"
				userID := "user-" + baseID
				require.NoError(
					t,
					client.Create(
						ctx,
						nbs.CreateDiskParams{
							ID:          baseID,
							BlockSize:   4096,
							BlocksCount: 1024,
							Kind:        types.DiskKind_DISK_KIND_SSD,
						},
					),
				)
				defer client.DeleteSync(recoveryContext(), baseID)

				require.NoError(
					t,
					client.CreateCheckpoint(
						ctx,
						nbs.CheckpointParams{
							DiskID:       baseID,
							CheckpointID: "image",
						},
					),
				)
				require.NoError(
					t,
					client.Create(
						ctx,
						nbs.CreateDiskParams{
							ID:                   userID,
							BlockSize:            4096,
							BlocksCount:          1024,
							Kind:                 types.DiskKind_DISK_KIND_SSD,
							BaseDiskID:           baseID,
							BaseDiskCheckpointID: "image",
						},
					),
				)
				defer client.DeleteSync(recoveryContext(), userID)

				task := &restoreDisksTask{
					poolStorage: recoveryPools(t, ctx, db),
					storage:     storage,
					nbsFactory: &checkpointFailureFactory{
						Factory: factory,
						client: &recoveryDescribeFailureClient{
							Client: client,
							bad:    userID,
						},
					},
					batchSize:      10,
					concurrency:    2,
					requestTimeout: 30 * time.Second,
					request: &protos.RestoreDisksRequest{
						CellId: "cell-a",
					},
					state: &protos.RestoreDisksTaskState{},
				}

				require.NoError(
					t,
					task.Run(ctx, &recoveryExecution{task: task}),
				)
				require.Equal(t, []string{userID}, task.state.FailedDiskIds)
				meta, err := storage.GetDiskMeta(ctx, baseID)
				require.NoError(t, err)
				require.Nil(t, meta)
				checkpoints, err := client.GetCheckpoints(ctx, baseID)
				require.NoError(t, err)
				require.Contains(t, checkpoints, "image")
			},
		)
	}
}

func TestRecoveryListsAllDiskMetadata(t *testing.T) {
	ctx := recoveryContext()
	db, storage := recoveryStores(t, ctx)
	defer db.Close(ctx)
	_, err := storage.CreateDisk(
		ctx,
		resources.DiskMeta{
			ID:            "future",
			CreateRequest: &protos.CreateDiskParams{},
			CreatingAt:    time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	)

	require.NoError(t, err)
	failed, err := storage.InsertMissingReadyDisks(
		ctx,
		[]resources.DiskMeta{
			{ID: "ready", ZoneID: "cell-a"},
			{ID: "deleting", ZoneID: "cell-a"},
		},
	)

	require.NoError(t, err)
	require.Empty(t, failed)
	_, err = storage.DeleteDisk(ctx, "deleting", "delete", time.Now())
	require.NoError(t, err)
	ids, err := storage.ListDiskIDs(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"ready", "future", "deleting"}, ids)
}

func recoveryPools(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
) pool_storage.Storage {

	folder := t.Name() + "/pools"
	config := &pools_config.PoolsConfig{StorageFolder: &folder}

	require.NoError(t, pool_storage.CreateYDBTables(ctx, config, db, false))
	storage, err := pool_storage.NewStorage(
		config,
		nil, // performanceConfig
		db,
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)
	return storage
}

type recordedPoolWrites struct {
	pool_storage.Storage
	batchSizes []int
}

func (s *recordedPoolWrites) RestoreBaseDiskSlots(
	ctx context.Context,
	slots []pool_storage.RestoredBaseDiskSlot,
) error {

	s.batchSizes = append(s.batchSizes, len(slots))
	return s.Storage.RestoreBaseDiskSlots(ctx, slots)
}
