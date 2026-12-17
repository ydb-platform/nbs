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
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	corelog "github.com/ydb-platform/nbs/library/go/core/log"
)

type recoveryDescriptionClient struct {
	nbs.Client
	ids     []string
	params  map[string]nbs.DiskParams
	failure string
	mu      sync.Mutex
	calls   map[string]int
	active  int
	maximum int
	barrier chan struct{}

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

	if id == c.failure {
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
	require.False(t, inventory.systemDiskIDs["legacy-base"])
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

func TestRecoveryFiltersExistingMetadata(t *testing.T) {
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
	require.Equal(t, []string{"missing"}, inventory.diskIDs)
	require.Equal(t, map[string]int{"missing": 1}, client.calls)

	task.storage = &recoveryMetadataStorage{err: fmt.Errorf("list failed")}

	_, err = task.describeDisks(recoveryUnitContext(), client)
	require.ErrorContains(t, err, "list failed")
	require.Equal(t, map[string]int{"missing": 1}, client.calls)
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
	require.NotContains(t, inventory.systemDiskIDs, "base-not-a-uuid")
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
