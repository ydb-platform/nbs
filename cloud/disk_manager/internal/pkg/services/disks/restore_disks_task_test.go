package disks

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	corelog "github.com/ydb-platform/nbs/library/go/core/log"
)

type recoveryDescriptionClient struct {
	nbs.Client
	ids      []string
	params   map[string]nbs.DiskParams
	failure  string
	failures map[string]bool
	mu       sync.Mutex
	calls    map[string]int
	active   int
	maximum  int
	barrier  chan struct{}

	barrierSize int
	once        sync.Once
}

func (c *recoveryDescriptionClient) List(context.Context) ([]string, error) {
	return append([]string(nil), c.ids...), nil
}

func (c *recoveryDescriptionClient) Describe(
	ctx context.Context,
	id string,
) (nbs.DiskParams, error) {

	c.mu.Lock()
	c.calls[id]++
	c.active++
	if c.active > c.maximum {
		c.maximum = c.active
	}

	if c.barrier != nil && c.active >= c.barrierSize {
		c.once.Do(
			func() {
				close(c.barrier)
			},
		)
	}

	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.active--
		c.mu.Unlock()
	}()
	if c.barrier != nil {
		select {
		case <-c.barrier:
		case <-ctx.Done():
			return nbs.DiskParams{}, ctx.Err()
		}
	}

	if id == c.failure || c.failures[id] {
		return nbs.DiskParams{}, fmt.Errorf("description failed")
	}

	return c.params[id], nil
}

func (c *recoveryDescriptionClient) GetCheckpoints(
	context.Context,
	string,
) ([]string, error) {

	return []string{"image"}, nil
}

func TestRecoveryParallelDescriptions(t *testing.T) {
	for _, concurrency := range []int{1, 3} {
		t.Run(
			fmt.Sprint(concurrency),
			func(t *testing.T) {
				ctx, cancel := context.WithTimeout(
					recoveryUnitContext(),
					time.Second,
				)
				defer cancel()
				client := &recoveryDescriptionClient{
					params:      make(map[string]nbs.DiskParams),
					calls:       make(map[string]int),
					barrier:     make(chan struct{}),
					barrierSize: concurrency,
				}

				for i := 0; i < 100; i++ {
					id := fmt.Sprintf("disk-%03d", i)
					client.ids = append(client.ids, id)
					client.params[id] = nbs.DiskParams{
						BlockSize:   4096,
						BlocksCount: 1024,
					}
				}

				task := &restoreDisksTask{
					storage:     &recoveryMetadataStorage{},
					concurrency: concurrency,
					request:     &protos.RestoreDisksRequest{CellId: "cell"},
					state:       &protos.RestoreDisksTaskState{},
				}

				inventory, err := task.describeDisks(ctx, client)
				require.NoError(t, err)
				require.Len(t, inventory.descriptions, 100)
				require.Equal(t, concurrency, client.maximum)
				for _, count := range client.calls {
					require.Equal(t, 1, count)
				}

				state, err := task.Save()
				require.NoError(t, err)
				require.Empty(t, state)
			},
		)
	}
}

func TestRecoveryIdentifiesServicesWithoutPrefixes(t *testing.T) {
	client := &recoveryDescriptionClient{
		ids: []string{
			"legacy-base",
			"legacy-proxy",
			"user",
			"plain",
			"orphan",
		},
		calls: make(map[string]int),
		params: map[string]nbs.DiskParams{
			"legacy-base": {
				BlockSize:   4096,
				BlocksCount: 1024,
			},
			"legacy-proxy": {
				IsSystem:   true,
				BaseDiskID: "user",
			},
			"user": {
				BaseDiskID:           "legacy-base",
				BaseDiskCheckpointID: "image",
			},
			"plain":  {},
			"orphan": {IsSystem: true},
		},
	}

	task := &restoreDisksTask{
		storage:     &recoveryMetadataStorage{},
		concurrency: 3,
		request:     &protos.RestoreDisksRequest{CellId: "cell"},
		state:       &protos.RestoreDisksTaskState{},
	}

	inventory, err := task.describeDisks(
		recoveryUnitContext(),
		client,
	)
	require.NoError(t, err)
	require.True(t, inventory.systemDiskIDs["legacy-base"])
	require.True(t, inventory.baseDiskIDs["legacy-base"])
	require.True(t, inventory.systemDiskIDs["legacy-proxy"])
	require.True(t, inventory.systemDiskIDs["orphan"])
	require.False(t, inventory.systemDiskIDs["user"])
	require.False(t, inventory.systemDiskIDs["plain"])
}

func recoveryUnitContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.InfoLevel),
	)
}

func TestRecoveryCapsWorkersToDiskCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(recoveryUnitContext(), time.Second)
	defer cancel()
	client := &recoveryDescriptionClient{
		ids:         []string{"one", "two"},
		calls:       make(map[string]int),
		params:      make(map[string]nbs.DiskParams),
		barrier:     make(chan struct{}),
		barrierSize: 2,
	}

	task := &restoreDisksTask{
		storage:     &recoveryMetadataStorage{},
		concurrency: 8,
		request:     &protos.RestoreDisksRequest{CellId: "cell"},
		state:       &protos.RestoreDisksTaskState{},
	}

	_, err := task.describeDisks(ctx, client)
	require.NoError(t, err)
	require.Equal(t, 2, client.maximum)
	client.ids = nil
	inventory, err := task.describeDisks(ctx, client)
	require.NoError(t, err)
	require.Empty(t, inventory.descriptions)
}

func TestRecoveryBoundsDiagnosticState(t *testing.T) {
	task := &restoreDisksTask{
		storage: &recoveryMetadataStorage{},
		restoreConfig: &config.DisksRestoreConfig{
			MaxReportedIDs: proto.Uint32(3),
		},
	}

	maxReportedIDs := 3
	ids := []string{}

	seen := make(map[string]struct{})

	for i := 0; i < maxReportedIDs+10; i++ {
		var truncated bool
		ids, truncated = task.appendReportedID(ids, seen, fmt.Sprint(i))
		require.Equal(t, i >= maxReportedIDs, truncated)
	}

	require.Len(t, ids, maxReportedIDs)
	ids, truncated := task.appendReportedID(ids, seen, "0")
	require.False(t, truncated)
	require.Len(t, ids, maxReportedIDs)
	task.state = &protos.RestoreDisksTaskState{
		FailedDiskIds: append(ids, "extra"),
	}

	task.initReportedIDs()
	require.Len(t, task.state.FailedDiskIds, maxReportedIDs)
	require.True(t, task.state.FailedDiskIdsTruncated)
}

type recoveryMetadataStorage struct {
	resources.Storage
	ids []string
	err error
}

func (s *recoveryMetadataStorage) ListDiskIDs(
	context.Context,
) ([]string, error) {

	return s.ids, s.err
}

func TestRecoveryDescribesExistingMetadataForPoolRecovery(t *testing.T) {
	client := &recoveryDescriptionClient{
		ids:   []string{"existing", "missing"},
		calls: make(map[string]int),
	}

	task := &restoreDisksTask{
		storage:     &recoveryMetadataStorage{ids: []string{"existing"}},
		concurrency: 1,
		request:     &protos.RestoreDisksRequest{CellId: "cell"},
		state:       &protos.RestoreDisksTaskState{},
	}

	inventory, err := task.describeDisks(
		recoveryUnitContext(),
		client,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"existing", "missing"}, inventory.diskIDs)
	require.True(t, inventory.diskIDsExistingInDatabase["existing"])
	require.Equal(t, map[string]int{"existing": 1, "missing": 1}, client.calls)

	task.storage = &recoveryMetadataStorage{err: fmt.Errorf("list failed")}

	_, err = task.describeDisks(recoveryUnitContext(), client)
	require.ErrorContains(t, err, "list failed")
	require.Equal(t, map[string]int{"existing": 1, "missing": 1}, client.calls)
}

func TestRecoveryIdentifiesUUIDBaseDisksDespiteDescribeFailure(t *testing.T) {
	for _, prefix := range []string{"", "base-"} {
		t.Run(
			prefix,
			func(t *testing.T) {
				baseID := prefix + "a43bc534-1a91-4ab8-97fe-96d61de9a904"
				client := &recoveryDescriptionClient{
					ids:     []string{baseID, "overlay"},
					calls:   make(map[string]int),
					failure: "overlay",
				}

				task := &restoreDisksTask{
					storage:     &recoveryMetadataStorage{},
					concurrency: 1,
					request:     &protos.RestoreDisksRequest{CellId: "cell"},
					state:       &protos.RestoreDisksTaskState{},
				}

				inventory, err := task.describeDisks(
					recoveryUnitContext(),
					client,
				)
				require.NoError(t, err)
				require.True(t, inventory.systemDiskIDs[baseID])
				require.Equal(t, []string{"overlay"}, task.state.FailedDiskIds)
			},
		)
	}
}

func TestRecoveryBaseDiskIDFormat(t *testing.T) {
	task := &restoreDisksTask{basePrefix: "configured-"}

	for _, id := range []string{
		"a43bc534-1a91-4ab8-97fe-96d61de9a904",
		"base-a43bc534-1a91-4ab8-97fe-96d61de9a904",
		"configured-a43bc534-1a91-4ab8-97fe-96d61de9a904",
		"A43BC534-1A91-4AB8-B7FE-96D61DE9A904",
	} {
		require.True(t, task.isBaseDiskID(id), id)
	}

	for _, id := range []string{
		"user-a43bc534-1a91-4ab8-97fe-96d61de9a904",
		"a43bc534-1a91-1ab8-97fe-96d61de9a904",
		"a43bc534-1a91-4ab8-77fe-96d61de9a904",
		"a43bc5341a914ab897fe96d61de9a904",
		"a43bc534-1a91-4ab8-97fe-96d61de9a904-extra",
		"base-user",
	} {
		require.False(t, task.isBaseDiskID(id), id)
	}
}

func TestRecoveryRejectsDisabledParentZone(t *testing.T) {
	for _, disabled := range []string{"cell", "zone"} {
		t.Run(
			disabled,
			func(t *testing.T) {
				task := &restoreDisksTask{
					disabledZones: common.NewDisabledZones([]string{disabled}),
					cellsConfig: &cells_config.CellsConfig{
						Cells: map[string]*cells_config.ZoneCells{
							"zone": {Cells: []string{"cell"}},
						},
					},
					batchSize:      1,
					concurrency:    1,
					requestTimeout: time.Second,
					request:        &protos.RestoreDisksRequest{CellId: "cell"},
				}

				err := task.Run(recoveryUnitContext(), nil)
				require.ErrorIs(t, err, &common.DisabledZoneError{})

				require.True(t, common.IsDisabledZoneError(err))
			},
		)
	}
}

func TestRecoverySystemDiskClassification(t *testing.T) {
	uuid := "a43bc534-1a91-4ab8-97fe-96d61de9a904"
	params := map[string]nbs.DiskParams{
		uuid:                    {},
		"base-" + uuid:          {},
		"configured-" + uuid:    {},
		"base-not-a-uuid":       {},
		"configured-not-a-uuid": {},
		"proxy-no-flag":         {BaseDiskID: "ordinary"},
		"proxy_no_flag":         {},
		"custom-no-flag":        {},
		"flagged":               {IsSystem: true},
		"ordinary":              {},
		"user-overlay":          {BaseDiskID: "base-not-a-uuid"},
	}

	client := &recoveryDescriptionClient{
		params: params,
		calls:  make(map[string]int),
	}

	for id := range params {
		client.ids = append(client.ids, id)
	}

	task := &restoreDisksTask{
		storage:     &recoveryMetadataStorage{},
		concurrency: 2,
		basePrefix:  "configured-",
		proxyPrefix: "custom-",
		request:     &protos.RestoreDisksRequest{CellId: "cell"},
		state:       &protos.RestoreDisksTaskState{},
	}

	inventory, err := task.describeDisks(recoveryUnitContext(), client)
	require.NoError(t, err)
	require.Equal(
		t,
		map[string]bool{
			uuid:                 true,
			"base-" + uuid:       true,
			"configured-" + uuid: true,
			"base-not-a-uuid":    true,
			"proxy-no-flag":      true,
			"proxy_no_flag":      true,
			"custom-no-flag":     true,
			"flagged":            true,
		},
		inventory.systemDiskIDs,
	)

	// Empty configured prefixes do not classify arbitrary user disks.
	task.basePrefix = ""
	task.proxyPrefix = ""
	inventory, err = task.describeDisks(recoveryUnitContext(), client)
	require.NoError(t, err)
	require.NotContains(t, inventory.systemDiskIDs, "custom-no-flag")
	require.NotContains(t, inventory.systemDiskIDs, "configured-"+uuid)
	require.NotContains(t, inventory.systemDiskIDs, "ordinary")
	// The explicit overlay reference identifies this base without a prefix.
	require.Contains(t, inventory.systemDiskIDs, "base-not-a-uuid")
	require.True(t, inventory.systemDiskIDs["base-"+uuid])
	require.True(t, inventory.systemDiskIDs[uuid])
}

type recoveryWarningLogger struct {
	logging.Logger
	messages []string
}

func (l *recoveryWarningLogger) Warn(msg string, fields ...corelog.Field) {
	l.messages = append(l.messages, msg)
}

func TestRecoveryWarnsAboutProxyOverlays(t *testing.T) {
	logger := &recoveryWarningLogger{
		Logger: logging.NewStderrLogger(logging.InfoLevel),
	}

	ctx := logging.SetLogger(context.Background(), logger)
	client := &recoveryDescriptionClient{
		ids: []string{"proxy-one", "proxy_two", "custom-three", "flagged"},
		params: map[string]nbs.DiskParams{
			"flagged": {IsSystem: true, BaseDiskID: "ordinary"},
		},
		calls: make(map[string]int),
	}

	task := &restoreDisksTask{
		storage:     &recoveryMetadataStorage{},
		concurrency: 1,
		proxyPrefix: "custom-",
		request:     &protos.RestoreDisksRequest{CellId: "cell"},
		state:       &protos.RestoreDisksTaskState{},
	}

	_, err := task.describeDisks(ctx, client)
	require.NoError(t, err)
	require.Len(t, logger.messages, 3)
	for i, id := range []string{
		"custom-three", "proxy-one", "proxy_two",
	} {
		require.Contains(t, logger.messages[i], id)
		require.Contains(t, logger.messages[i], "cell=\"cell\"")
	}
}

type recoveryPoolBatches struct {
	pool_storage.Storage
	sizes   []int
	batches [][]pool_storage.RestoredBaseDiskSlot
	errors  []error
}

func (s *recoveryPoolBatches) RestoreBaseDiskSlots(
	_ context.Context,
	slots []pool_storage.RestoredBaseDiskSlot,
) error {

	s.sizes = append(s.sizes, len(slots))
	batch := append([]pool_storage.RestoredBaseDiskSlot{}, slots...)
	s.batches = append(s.batches, batch)
	if len(s.errors) >= len(s.sizes) {
		return s.errors[len(s.sizes)-1]
	}

	return nil
}

type recoverySaveContext struct{ tasks.ExecutionContext }

func (s *recoverySaveContext) SaveState(context.Context) error {
	return nil
}

func TestRecoveryReportsIncompleteInventory(t *testing.T) {
	client := &recoveryDescriptionClient{
		ids:     []string{"base", "overlay-a", "overlay-b", "unreadable"},
		calls:   make(map[string]int),
		failure: "unreadable",
		params: map[string]nbs.DiskParams{
			"base": {
				IsSystem:    true,
				BlockSize:   4096,
				BlocksCount: 1024,
			},
			"overlay-a": {
				BlockSize:            4096,
				BlocksCount:          1024,
				BaseDiskID:           "base",
				BaseDiskCheckpointID: "image",
				Kind:                 types.DiskKind_DISK_KIND_SSD,
			},
			"overlay-b": {
				BlockSize:            4096,
				BlocksCount:          1024,
				BaseDiskID:           "base",
				BaseDiskCheckpointID: "image",
				Kind:                 types.DiskKind_DISK_KIND_SSD,
			},
		},
	}

	pools := &recoveryPoolBatches{}

	task := &restoreDisksTask{
		storage:        &recoveryMetadataStorage{},
		concurrency:    2,
		batchSize:      1,
		requestTimeout: time.Second,
		poolStorage:    pools,
		request:        &protos.RestoreDisksRequest{CellId: "cell"},
		state:          &protos.RestoreDisksTaskState{},
	}

	logger := &recoveryWarningLogger{
		Logger: logging.NewStderrLogger(logging.InfoLevel),
	}

	ctx := logging.SetLogger(context.Background(), logger)
	inventory, err := task.describeDisks(ctx, client)
	require.NoError(t, err)
	require.Equal(t, []string{"unreadable"}, inventory.undescribedDiskIDs)
	require.Len(t, logger.messages, 1)
	require.Contains(t, logger.messages[0], "failed to describe disks")
	require.Contains(t, logger.messages[0], "unreadable")
	require.Contains(
		t,
		logger.messages[0],
		"base disks might have missing slots",
	)
	require.NoError(
		t,
		task.restorePools(
			recoveryUnitContext(),
			&recoverySaveContext{},
			client,
			inventory,
		),
	)
	require.Equal(t, []int{2}, pools.sizes)
	require.Empty(t, task.state.UnresolvedBaseDiskIds)
	// Repeated reports use hash sets, including after state is reloaded.
	request, err := proto.Marshal(task.request)
	require.NoError(t, err)
	state, err := task.Save()
	require.NoError(t, err)
	require.NoError(t, task.Load(request, state))
	task.failed(recoveryUnitContext(), "unreadable", fmt.Errorf("again"))
	require.Equal(t, []string{"unreadable"}, task.state.FailedDiskIds)
}

func TestRecoveryBatchesWholeBaseDisks(t *testing.T) {
	for _, batchSize := range []int{1, 2, 3} {
		t.Run(
			fmt.Sprint(batchSize),
			func(t *testing.T) {
				inventory := &recoveryInventory{
					descriptions:  make(map[string]nbs.DiskParams),
					baseDiskIDs:   make(map[string]bool),
					systemDiskIDs: make(map[string]bool),
				}

				baseDiskIDs := []string{"base-a", "base-b", "base-c"}
				for i, baseDiskID := range baseDiskIDs {
					inventory.baseDiskIDs[baseDiskID] = true
					inventory.systemDiskIDs[baseDiskID] = true
					inventory.descriptions[baseDiskID] = nbs.DiskParams{
						BlockSize: 4096, BlocksCount: 1024,
					}

					for j := 0; j < 3-i; j++ {
						diskID := fmt.Sprintf("%s-overlay-%d", baseDiskID, j)
						inventory.diskIDs = append(inventory.diskIDs, diskID)
						inventory.descriptions[diskID] = nbs.DiskParams{
							BlockSize: 4096, BlocksCount: 1024,
							Kind:                 types.DiskKind_DISK_KIND_SSD,
							BaseDiskID:           baseDiskID,
							BaseDiskCheckpointID: "image",
						}
					}
				}

				pools := &recoveryPoolBatches{}

				task := &restoreDisksTask{
					poolStorage:    pools,
					batchSize:      batchSize,
					requestTimeout: time.Second,
					request:        &protos.RestoreDisksRequest{CellId: "cell"},
					state:          &protos.RestoreDisksTaskState{},
				}

				client := &recoveryDescriptionClient{}

				require.NoError(
					t,
					task.restorePools(
						recoveryUnitContext(),
						&recoverySaveContext{},
						client,
						inventory,
					),
				)
				require.Empty(t, task.state.UnresolvedBaseDiskIds)
				require.Equal(t, "base-c", task.state.LastBaseDiskId)
				seen := make(map[string]int)
				for batchIndex, slots := range pools.batches {
					bases := make(map[string]bool)
					for _, slot := range slots {
						baseDiskID := slot.BaseDiskID
						if previous, ok := seen[baseDiskID]; ok {
							require.Equal(t, previous, batchIndex)
						}

						seen[baseDiskID] = batchIndex
						bases[baseDiskID] = true
					}

					require.LessOrEqual(t, len(bases), batchSize)
				}

				require.Len(t, seen, 3)
				switch batchSize {
				case 1:
					require.Equal(t, []int{3, 2, 1}, pools.sizes)
				case 2:
					require.Equal(t, []int{5, 1}, pools.sizes)
				case 3:
					require.Equal(t, []int{6}, pools.sizes)
				}

				// A failed batch reports all affected bases and continues.
				pools = &recoveryPoolBatches{
					errors: []error{fmt.Errorf("write failed")},
				}

				task.poolStorage = pools
				task.state = &protos.RestoreDisksTaskState{}

				require.NoError(
					t,
					task.restorePools(
						recoveryUnitContext(),
						&recoverySaveContext{},
						client,
						inventory,
					),
				)
				require.Len(t, task.state.UnresolvedBaseDiskIds, batchSize)
				require.Equal(t, "base-c", task.state.LastBaseDiskId)
			},
		)
	}
}

func TestRecoveryPreservesBasesWithoutSlots(t *testing.T) {
	for _, hasDependent := range []bool{false, true} {
		t.Run(
			fmt.Sprint(hasDependent),
			func(t *testing.T) {

				logger := &recoveryWarningLogger{
					Logger: logging.NewStderrLogger(logging.InfoLevel),
				}

				ctx := logging.SetLogger(context.Background(), logger)
				inventory := &recoveryInventory{
					diskIDs:     []string{"base"},
					baseDiskIDs: map[string]bool{"base": true},
					descriptions: map[string]nbs.DiskParams{
						"base": {BlockSize: 4096, BlocksCount: 1024},
					},
					systemDiskIDs: map[string]bool{"base": true},
				}

				if hasDependent {
					inventory.diskIDs = append(inventory.diskIDs, "proxy")
					inventory.descriptions["proxy"] = nbs.DiskParams{
						BaseDiskID: "base",
					}
					inventory.systemDiskIDs["proxy"] = true
				}

				pools := &recoveryPoolBatches{}
				task := &restoreDisksTask{
					poolStorage:    pools,
					batchSize:      1,
					requestTimeout: time.Second,
					request:        &protos.RestoreDisksRequest{CellId: "cell"},
					state:          &protos.RestoreDisksTaskState{},
				}

				require.NoError(
					t,
					task.restorePools(
						ctx,
						&recoverySaveContext{},
						&recoveryDescriptionClient{},
						inventory,
					),
				)
				require.Empty(t, pools.batches)
				require.Equal(t, "base", task.state.LastBaseDiskId)
				require.Len(t, logger.messages, 1)
				if hasDependent {
					require.Equal(
						t,
						[]string{"base"},
						task.state.UnresolvedBaseDiskIds,
					)
					require.Contains(
						t,
						logger.messages[0],
						"unresolved dependents",
					)
				} else {
					require.Empty(t, task.state.UnresolvedBaseDiskIds)
					require.Contains(t, logger.messages[0], "no slots")
				}
			},
		)
	}
}

func TestRecoveryTruncatesUndescribedDiskWarning(t *testing.T) {
	for _, limit := range []uint32{0, 2, 3, 4} {
		t.Run(
			fmt.Sprint(limit),
			func(t *testing.T) {

				logger := &recoveryWarningLogger{
					Logger: logging.NewStderrLogger(logging.InfoLevel),
				}
				ctx := logging.SetLogger(context.Background(), logger)
				client := &recoveryDescriptionClient{
					ids:      []string{"c", "a", "b"},
					calls:    make(map[string]int),
					failures: map[string]bool{"a": true, "b": true, "c": true},
				}
				task := &restoreDisksTask{
					storage: &recoveryMetadataStorage{},
					restoreConfig: &config.DisksRestoreConfig{
						MaxReportedIDs: proto.Uint32(limit),
					},
					concurrency: 2,
					request:     &protos.RestoreDisksRequest{CellId: "cell"},
					state:       &protos.RestoreDisksTaskState{},
				}
				inventory, err := task.describeDisks(ctx, client)
				require.NoError(t, err)
				ids := []string{"a", "b", "c"}
				require.Equal(t, ids, inventory.undescribedDiskIDs)
				require.Len(t, logger.messages, 1)
				shown := min(int(limit), len(ids))
				require.Contains(
					t,
					logger.messages[0],
					fmt.Sprintf(
						"failed to describe disks %q (omitted=%d)",
						ids[:shown],
						len(ids)-shown,
					),
				)
			},
		)
	}
}
