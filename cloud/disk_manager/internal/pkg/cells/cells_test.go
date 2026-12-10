package cells

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func newContext() context.Context {
	return logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
}

////////////////////////////////////////////////////////////////////////////////

const (
	shardedZoneID = "zone-a"
	cellID1       = "zone-a"
	cellID2       = "zone-a-shard1"
	otherZoneID   = "zone-b"
)

////////////////////////////////////////////////////////////////////////////////

func testSelectCellForLocalDiskCellReturnsAnError(
	t *testing.T,
	correctCellResponseLatency time.Duration,
	emptyCellResponseLatency time.Duration,
	correctCellReturnsError bool,
) {

	ctx := context.Background()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClientCorrectCell := nbs_mocks.NewClientMock()
	nbsClientEmptyCell := nbs_mocks.NewClientMock()
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
		},
	}
	agentIDs := []string{"agent1"}

	nbsFactory.On(
		"GetClient",
		mock.Anything,
		cellID1,
	).Return(nbsClientCorrectCell, nil)

	// If got a result, don't wait for other cells.
	nbsFactory.On(
		"GetClient",
		mock.Anything,
		cellID2,
	).Return(nbsClientEmptyCell, nil)

	correctCellError := error(nil)
	emptyCellError := assert.AnError
	if correctCellReturnsError {
		correctCellError = assert.AnError
		emptyCellError = nil
	}

	nbsClientCorrectCell.On("QueryAvailableStorage", mock.Anything, agentIDs).
		After(correctCellResponseLatency).
		Return(
			[]nbs.AvailableStorageInfo{
				{
					AgentID:    "agent1",
					ChunkSize:  4096,
					ChunkCount: 10,
				},
			},
			correctCellError,
		)
	nbsClientEmptyCell.On("QueryAvailableStorage", mock.Anything, agentIDs).
		After(emptyCellResponseLatency).
		Return(
			[]nbs.AvailableStorageInfo(nil),
			emptyCellError,
		)

	cellSelector := cellSelector{
		config:     config,
		nbsFactory: nbsFactory,
	}

	selectedClient, err := cellSelector.SelectCellForLocalDisk(
		ctx,
		cellID1,
		agentIDs,
	)
	if correctCellReturnsError {
		require.Error(t, err)
		require.Nil(t, selectedClient)
	} else {
		require.NoError(t, err)
		require.Equal(t, nbsClientCorrectCell, selectedClient)
	}

	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClientCorrectCell, nbsClientEmptyCell)
}

////////////////////////////////////////////////////////////////////////////////

func TestCellsIsFolderAllowed(t *testing.T) {
	testCases := []struct {
		name            string
		excludedFolders []string
		includedFolders []string
		mustBeAllowed   []string
		mustBeDenied    []string
	}{
		{name: "Empty config", mustBeAllowed: []string{"anyFolder"}},
		{
			name:            "Excluded folders only",
			excludedFolders: []string{"excludedFolderID"},
			mustBeDenied:    []string{"excludedFolderID"},
			mustBeAllowed:   []string{"otherFolderID"},
		},
		{
			name:            "Excluded and included folders",
			excludedFolders: []string{"excludedFolderID"},
			includedFolders: []string{"includedFolderID"},
			mustBeDenied:    []string{"excludedFolderID", "otherFolderID"},
			mustBeAllowed:   []string{"includedFolderID"},
		},
		{
			name:            "Included and excluded folders are the same",
			excludedFolders: []string{"includedAndExcludedFolderID"},
			includedFolders: []string{"includedAndExcludedFolderID"},
			mustBeDenied:    []string{"includedAndExcludedFolderID"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			config := &cells_config.CellsConfig{
				FolderDenyList:  testCase.excludedFolders,
				FolderAllowList: testCase.includedFolders,
			}

			selector := cellSelector{
				config: config,
			}

			for _, folderID := range testCase.mustBeAllowed {
				require.True(t, selector.isFolderAllowed(folderID))
			}

			for _, folderID := range testCase.mustBeDenied {
				require.False(t, selector.isFolderAllowed(folderID))
			}
		})
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestCellSelectorSelectsCorrectCell(t *testing.T) {
	ctx := newContext()

	policy := cells_config.CellSelectionPolicy_FIRST_IN_CONFIG
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID2, cellID1}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
		CellSelectionPolicy: &policy,
	}

	selector := cellSelector{
		config: config,
	}

	selectedCell, err := selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		true, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, shardedZoneID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell) // First in the config.

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		cellID2,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		otherZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, otherZoneID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		"incorrectZoneID",
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "incorrect zone ID provided")
	require.Empty(t, selectedCell)
}

func TestCellSelectorSelectsDedicatedCell(t *testing.T) {
	ctx := newContext()

	const directCellID = "zone-a-direct"

	policy := cells_config.CellSelectionPolicy_FIRST_IN_CONFIG
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {
				Cells: []string{cellID1, cellID2},
				DiskKindToDedicatedCell: map[string]string{
					"ssd-direct-mirror3of5-group": directCellID,
				},
			},
		},
		FolderDenyList:      []string{"denied-folder"},
		CellSelectionPolicy: &policy,
	}

	selector := cellSelector{
		config: config,
	}

	selectedCell, err := selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID1, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, directCellID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"denied-folder",
		types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, directCellID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP,
		true, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, shardedZoneID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		directCellID,
		"folder",
		types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP,
		true, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, directCellID, selectedCell)

	selectedCell, err = selector.selectCellForDisk(
		ctx,
		directCellID,
		"folder",
		types.DiskKind_DISK_KIND_SSD_DIRECT_MIRROR3OF5_GROUP,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, directCellID, selectedCell)

	_, err = selector.selectCellForDisk(
		ctx,
		directCellID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.ErrorContains(t, err, "is dedicated to ssd-direct-mirror3of5-group disks")

	_, err = selector.selectCellForDisk(
		ctx,
		directCellID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		true, // requireExactCellIDMatch
	)
	require.ErrorContains(t, err, "is dedicated to ssd-direct-mirror3of5-group disks")

	_, err = selector.selectCellForPlacementGroup(ctx, directCellID)
	require.ErrorContains(t, err, "is dedicated to ssd-direct-mirror3of5-group disks")

	require.True(t, selector.ZoneContainsCell(shardedZoneID, directCellID))
	require.False(t, selector.ZoneContainsCell(otherZoneID, directCellID))

	cells, err := selector.ResolveCells(shardedZoneID)
	require.NoError(t, err)
	require.Equal(t, []string{cellID1, cellID2}, cells)

	cells, err = selector.ResolveCells(directCellID)
	require.NoError(t, err)
	require.Equal(t, []string{directCellID}, cells)
}

func TestCellSelectorReturnsCorrectNBSClientIfConfigsIsNotSet(t *testing.T) {
	ctx := newContext()
	cellSelector := cellSelector{}

	selectedCell, err := cellSelector.selectCellForDisk(
		ctx,
		otherZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, otherZoneID, selectedCell)
}

func TestCellSelectorReturnsCorrectCellWithMaxFreeBytesPolicy(t *testing.T) {
	ctx := newContext()
	cellStorage := storage_mocks.NewStorageMock()

	policy := cells_config.CellSelectionPolicy_MAX_FREE_BYTES
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID2, cellID1}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
		CellSelectionPolicy: &policy,
	}

	cellStorage.On(
		"GetRecentClusterCapacities",
		ctx,
		shardedZoneID,
		types.DiskKind_DISK_KIND_SSD,
	).Return([]storage.ClusterCapacity{
		{FreeBytes: 2048, CellID: cellID1},
		{FreeBytes: 1024, CellID: cellID2},
	}, nil)

	selector := cellSelector{
		config:  config,
		storage: cellStorage,
	}

	selectedCell, err := selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID1, selectedCell)
}

func TestCellSelectorReturnsCorrectCellWithMaxFreeBytesPolicyIfNoCapacities(
	t *testing.T,
) {

	ctx := newContext()
	cellStorage := storage_mocks.NewStorageMock()

	policy := cells_config.CellSelectionPolicy_MAX_FREE_BYTES
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
		},
		CellSelectionPolicy: &policy,
	}

	cellStorage.On(
		"GetRecentClusterCapacities",
		ctx,
		shardedZoneID,
		types.DiskKind_DISK_KIND_SSD,
	).Return([]storage.ClusterCapacity{}, nil)

	selector := cellSelector{
		config:  config,
		storage: cellStorage,
	}

	selectedCell, err := selector.selectCellForDisk(
		ctx,
		shardedZoneID,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		false, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID1, selectedCell)
}

////////////////////////////////////////////////////////////////////////////////

func TestSelectCellForPlacementGroupFirstInConfig(t *testing.T) {
	ctx := newContext()

	policy := cells_config.CellSelectionPolicy_FIRST_IN_CONFIG
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID2, cellID1}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
		CellSelectionPolicy: &policy,
	}

	selector := cellSelector{
		config: config,
	}

	selectedCell, err := selector.selectCellForPlacementGroup(
		ctx,
		shardedZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell)

	selectedCell, err = selector.selectCellForPlacementGroup(
		ctx,
		cellID2,
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell)

	selectedCell, err = selector.selectCellForPlacementGroup(
		ctx,
		otherZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, otherZoneID, selectedCell)

	selectedCell, err = selector.selectCellForPlacementGroup(
		ctx,
		"incorrectZoneID",
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "incorrect zone ID provided")
	require.Empty(t, selectedCell)
}

func TestSelectCellForPlacementGroupNoConfig(t *testing.T) {
	ctx := newContext()
	selector := cellSelector{}

	selectedCell, err := selector.selectCellForPlacementGroup(
		ctx,
		otherZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, otherZoneID, selectedCell)
}

func TestSelectCellForPlacementGroupMaxFreeBytes(t *testing.T) {
	ctx := newContext()
	cellStorage := storage_mocks.NewStorageMock()

	policy := cells_config.CellSelectionPolicy_MAX_FREE_BYTES
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
		},
		CellSelectionPolicy: &policy,
	}

	cellStorage.On(
		"GetRecentClusterCapacities",
		ctx,
		shardedZoneID,
		mock.AnythingOfType("types.DiskKind"),
	).Return([]storage.ClusterCapacity{
		{FreeBytes: 1024, CellID: cellID1},
		{FreeBytes: 2048, CellID: cellID2},
	}, nil)

	selector := cellSelector{
		config:  config,
		storage: cellStorage,
	}

	selectedCell, err := selector.selectCellForPlacementGroup(
		ctx,
		shardedZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell)
}

func TestSelectCellForPlacementGroupMaxFreeBytesFiltersStaleCells(t *testing.T) {
	ctx := newContext()
	cellStorage := storage_mocks.NewStorageMock()

	policy := cells_config.CellSelectionPolicy_MAX_FREE_BYTES
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
		},
		CellSelectionPolicy: &policy,
	}

	// Stale cell "zone-a-removed" has the most free space but is no longer
	// in the config — it must be filtered out.
	cellStorage.On(
		"GetRecentClusterCapacities",
		ctx,
		shardedZoneID,
		mock.AnythingOfType("types.DiskKind"),
	).Return([]storage.ClusterCapacity{
		{FreeBytes: 1024, CellID: cellID1},
		{FreeBytes: 2048, CellID: cellID2},
		{FreeBytes: 4096, CellID: "zone-a-removed"},
	}, nil)

	selector := cellSelector{
		config:  config,
		storage: cellStorage,
	}

	selectedCell, err := selector.selectCellForPlacementGroup(
		ctx,
		shardedZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, selectedCell)
}

func TestSelectCellForPlacementGroupMaxFreeBytesNoCapacities(t *testing.T) {
	ctx := newContext()
	cellStorage := storage_mocks.NewStorageMock()

	policy := cells_config.CellSelectionPolicy_MAX_FREE_BYTES
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
		},
		CellSelectionPolicy: &policy,
	}

	cellStorage.On(
		"GetRecentClusterCapacities",
		ctx,
		shardedZoneID,
		mock.AnythingOfType("types.DiskKind"),
	).Return([]storage.ClusterCapacity{}, nil)

	selector := cellSelector{
		config:  config,
		storage: cellStorage,
	}

	selectedCell, err := selector.selectCellForPlacementGroup(
		ctx,
		shardedZoneID,
	)
	require.NoError(t, err)
	require.Equal(t, cellID1, selectedCell)
}

func TestResolveCellsWithConfig(t *testing.T) {
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
	}

	selector := cellSelector{
		config: config,
	}

	cells, err := selector.ResolveCells(shardedZoneID)
	require.NoError(t, err)
	require.Equal(t, []string{cellID1, cellID2}, cells)

	cells, err = selector.ResolveCells(otherZoneID)
	require.NoError(t, err)
	require.Equal(t, []string{otherZoneID}, cells)

	// Cell ID itself should be resolved.
	cells, err = selector.ResolveCells(cellID2)
	require.NoError(t, err)
	require.Equal(t, []string{cellID2}, cells)

	// Unknown zone should return an error.
	_, err = selector.ResolveCells("unknownZone")
	require.Error(t, err)
	require.ErrorContains(t, err, "incorrect zone ID provided")
}

func TestResolveCellsNoConfig(t *testing.T) {
	selector := cellSelector{}

	cells, err := selector.ResolveCells(otherZoneID)
	require.NoError(t, err)
	require.Equal(t, []string{otherZoneID}, cells)
}

////////////////////////////////////////////////////////////////////////////////

func TestSelectCellForLocalDiskReturnsCorrectNBSClient(t *testing.T) {
	ctx := context.Background()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient1 := nbs_mocks.NewClientMock()
	nbsClient2 := nbs_mocks.NewClientMock()
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			"zone-a": {Cells: []string{"zone-a", "zone-a-cell1"}},
		},
	}
	agentIDs := []string{"agent1"}

	nbsFactory.On("GetClient", mock.Anything, "zone-a").Return(nbsClient1, nil)
	nbsFactory.On(
		"GetClient",
		mock.Anything,
		"zone-a-cell1",
	).Return(nbsClient2, nil)

	nbsClient1.On("QueryAvailableStorage", mock.Anything, agentIDs).Return(
		[]nbs.AvailableStorageInfo{
			{
				AgentID:    "agent1",
				ChunkSize:  4096,
				ChunkCount: 10,
			},
		},
		nil,
	)
	nbsClient2.On("QueryAvailableStorage", mock.Anything, agentIDs).Return(
		[]nbs.AvailableStorageInfo{
			{
				AgentID:    "agent1",
				ChunkSize:  0,
				ChunkCount: 0,
			},
		},
		nil,
	)

	cellSelector := cellSelector{
		config:     config,
		nbsFactory: nbsFactory,
	}

	selectedClient, err := cellSelector.SelectCellForLocalDisk(
		ctx,
		"zone-a",
		agentIDs,
	)
	require.NoError(t, err)
	require.Equal(t, nbsClient1, selectedClient)
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient1, nbsClient2)
}

func TestSelectCellForLocalDiskShouldReturnErrorIfNoAvailableAgentsFound(
	t *testing.T,
) {

	ctx := context.Background()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient1 := nbs_mocks.NewClientMock()
	nbsClient2 := nbs_mocks.NewClientMock()
	config := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			"zone-a": {Cells: []string{"zone-a", "zone-a-cell1"}},
		},
	}
	agentIDs := []string{"agent1"}

	nbsFactory.On("GetClient", mock.Anything, "zone-a").Return(nbsClient1, nil)
	nbsFactory.On(
		"GetClient",
		mock.Anything, // ctx.
		"zone-a-cell1",
	).Return(nbsClient2, nil)

	// Agent is unavailable.
	nbsClient1.On("QueryAvailableStorage", mock.Anything, agentIDs).Return(
		[]nbs.AvailableStorageInfo{
			{
				AgentID:    "agent1",
				ChunkSize:  0,
				ChunkCount: 0,
			},
		},
		nil,
	)
	// No such agent in cell.
	nbsClient2.On("QueryAvailableStorage", mock.Anything, agentIDs).Return(
		[]nbs.AvailableStorageInfo{},
		nil,
	)

	cellSelector := cellSelector{
		config:     config,
		nbsFactory: nbsFactory,
	}

	selectedClient, err := cellSelector.SelectCellForLocalDisk(
		ctx,
		"zone-a",
		agentIDs,
	)
	require.Nil(t, selectedClient)
	require.Error(t, err)
	require.ErrorContains(
		t,
		err,
		"no cells with such agents in zone",
	)
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient1, nbsClient2)
}

func TestSelectCellForLocalDiskCellReturnsAnError(t *testing.T) {
	testCases := []struct {
		name                       string
		correctCellResponseLatency time.Duration
		emptyCellResponseLatency   time.Duration
	}{
		{
			name:                       "responses are not ordered",
			correctCellResponseLatency: 0,
			emptyCellResponseLatency:   0,
		},
		{
			name:                       "valid response is faster",
			correctCellResponseLatency: 0,
			emptyCellResponseLatency:   10 * time.Second,
		},
		{
			name:                       "error response is faster",
			correctCellResponseLatency: 10 * time.Second,
			emptyCellResponseLatency:   0,
		},
	}

	for _, testCase := range testCases {
		for _, correctCellReturnsError := range []bool{false, true} {
			testCaseName := testCase.name
			if correctCellReturnsError {
				testCaseName += " correct cell returns error"
			}

			t.Run(testCaseName, func(t *testing.T) {
				testSelectCellForLocalDiskCellReturnsAnError(
					t,
					testCase.correctCellResponseLatency,
					testCase.emptyCellResponseLatency,
					correctCellReturnsError,
				)
			})
		}
	}
}

func TestSelectCellForLocalDiskReturnsCorrectNBSClientIfConfigsIsNotSet(
	t *testing.T,
) {

	ctx := context.Background()
	nbsFactory := nbs_mocks.NewFactoryMock()
	nbsClient := nbs_mocks.NewClientMock()

	cellSelector := cellSelector{
		nbsFactory: nbsFactory,
	}

	nbsFactory.On("GetClient", mock.Anything, "zone-a").Return(nbsClient, nil)

	agentIDs := []string{"agent1"}

	client, err := cellSelector.SelectCellForLocalDisk(ctx, "zone-a", agentIDs)
	require.NoError(t, err)
	require.Equal(t, nbsClient, client)
	mock.AssertExpectationsForObjects(t, nbsFactory, nbsClient)
}

////////////////////////////////////////////////////////////////////////////////

func TestReplaceZoneIdWithCellIdInDiskMeta(t *testing.T) {
	ctx := context.Background()
	storage := resources_storage_mocks.NewStorageMock()
	cellsConfig := &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID1, cellID2}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
	}
	cellSelector := cellSelector{
		config: cellsConfig,
	}

	disk1 := &types.Disk{
		DiskId: "disk1",
		ZoneId: shardedZoneID,
	}
	disk2 := &types.Disk{
		DiskId: "disk2",
		ZoneId: otherZoneID,
	}
	disk3 := &types.Disk{
		DiskId: "disk3",
		ZoneId: otherZoneID,
	}
	disk4 := &types.Disk{
		DiskId: "disk4",
		ZoneId: otherZoneID,
	}

	storage.On("GetDiskMeta", ctx, "disk1").Return(&resources.DiskMeta{
		ZoneID: cellID2,
	}, nil)
	storage.On("GetDiskMeta", ctx, "disk2").Return(&resources.DiskMeta{
		ZoneID: otherZoneID,
	}, nil)
	storage.On("GetDiskMeta", ctx, "disk3").Return(&resources.DiskMeta{
		ZoneID: cellID1,
	}, nil)
	storage.On("GetDiskMeta", ctx, "disk4").Return(
		(*resources.DiskMeta)(nil),
		nil,
	)

	processedDisk1, err := cellSelector.ReplaceZoneIdWithCellIdInDiskMeta(
		ctx,
		storage,
		disk1,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		&types.Disk{DiskId: "disk1", ZoneId: cellID2},
		processedDisk1,
	)

	processedDisk2, err := cellSelector.ReplaceZoneIdWithCellIdInDiskMeta(
		ctx,
		storage,
		disk2,
	)
	require.NoError(t, err)
	require.Equal(t, disk2, processedDisk2) // Should get the exact disk.

	processedDisk3, err := cellSelector.ReplaceZoneIdWithCellIdInDiskMeta(
		ctx,
		storage,
		disk3,
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "is not in zone")
	require.Nil(t, processedDisk3)

	processedDisk4, err := cellSelector.ReplaceZoneIdWithCellIdInDiskMeta(
		ctx,
		storage,
		disk4,
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "no such disk:")
	require.Nil(t, processedDisk4)

	mock.AssertExpectationsForObjects(t, storage)
}

func TestReplaceZoneIdWithCellIdInDiskMetaIfConfigIsNotSet(t *testing.T) {
	ctx := context.Background()
	storage := resources_storage_mocks.NewStorageMock()
	cellSelector := cellSelector{}

	disk := &types.Disk{
		DiskId: "disk",
		ZoneId: otherZoneID,
	}

	processedDisk, err := cellSelector.ReplaceZoneIdWithCellIdInDiskMeta(
		ctx,
		storage,
		disk,
	)
	require.NoError(t, err)
	require.Equal(t, disk, processedDisk) // Should get the exact disk.

	mock.AssertExpectationsForObjects(t, storage)
}

func TestCellsBelongToSameZone(t *testing.T) {
	// Each public zone lists its main cell under the zone ID.
	selector := &cellSelector{
		config: &cells_config.CellsConfig{
			Cells: map[string]*cells_config.ZoneCells{
				"zone-a": {
					Cells: []string{"zone-a", "a-1", "a-2"},
					DiskKindToDedicatedCell: map[string]string{
						"ssd": "a-dedicated",
					},
				},
				"zone-b": {Cells: []string{"zone-b", "b-1"}},
			},
		},
	}

	// Match regular, main, and dedicated cells against the zone map.
	for _, test := range []struct {
		source, target string
		expected       bool
	}{
		{"a-1", "a-2", true},
		{"zone-a", "a-1", true},
		{"a-1", "zone-a", true},
		{"a-dedicated", "a-2", true},
		{"a-1", "b-1", false},
		{"a-1", "zone-b", false},
		{"unknown", "a-1", false},
		{"", "", false},
	} {
		require.Equal(
			t,
			test.expected,
			selector.CellsBelongToSameZone(test.source, test.target),
			test,
		)
	}

	// Without a cell map, only identical nonempty IDs match.
	withoutConfig := &cellSelector{}
	require.True(t, withoutConfig.CellsBelongToSameZone("cell", "cell"))
	require.False(t, withoutConfig.CellsBelongToSameZone("a", "b"))
}
