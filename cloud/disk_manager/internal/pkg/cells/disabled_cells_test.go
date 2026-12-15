package cells

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
)

////////////////////////////////////////////////////////////////////////////////

func newZonePolicy(disabled ...string) *zones.Policy {
	return zones.NewPolicy(&server_config.DisabledZonesConfig{Zones: disabled})
}

func newCellsConfig(
	policy cells_config.CellSelectionPolicy,
) *cells_config.CellsConfig {

	return &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			shardedZoneID: {Cells: []string{cellID2, cellID1}},
			otherZoneID:   {Cells: []string{otherZoneID}},
		},
		CellSelectionPolicy: &policy,
	}
}

////////////////////////////////////////////////////////////////////////////////

// New resources are placed only into the cells that are not disabled. A zone
// without such cells fails with the error of a disabled zone.
func TestCellSelectorWithDisabledCells(t *testing.T) {
	firstInConfig := cells_config.CellSelectionPolicy_FIRST_IN_CONFIG
	maxFreeBytes := cells_config.CellSelectionPolicy_MAX_FREE_BYTES

	testCases := []struct {
		name            string
		selectionPolicy cells_config.CellSelectionPolicy
		disabled        []string
		// Empty, if the zone has no cells to place resources into.
		expectedCellID string
	}{
		{
			name:            "disabled cell is the first in the config",
			selectionPolicy: firstInConfig,
			disabled:        []string{cellID2},
			expectedCellID:  cellID1,
		},
		{
			name:            "disabled cell has the most free bytes",
			selectionPolicy: maxFreeBytes,
			disabled:        []string{cellID2},
			expectedCellID:  cellID1,
		},
		{
			name:            "all cells are disabled",
			selectionPolicy: firstInConfig,
			disabled:        []string{cellID1, cellID2},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := newContext()
			cellStorage := storage_mocks.NewStorageMock()
			// Capacity of a disabled cell may be still known.
			cellStorage.On(
				"GetRecentClusterCapacities",
				ctx,
				mock.Anything, // zoneID
				mock.Anything, // kind
			).Return([]storage.ClusterCapacity{
				{FreeBytes: 1024, CellID: cellID1},
				{FreeBytes: 2048, CellID: cellID2},
			}, nil)

			selector := cellSelector{
				config:     newCellsConfig(testCase.selectionPolicy),
				zonePolicy: newZonePolicy(testCase.disabled...),
				storage:    cellStorage,
			}

			selections := map[string]func() (string, error){
				"disk": func() (string, error) {
					return selector.selectCellForDisk(
						ctx,
						shardedZoneID,
						"folder",
						types.DiskKind_DISK_KIND_SSD,
						false, // requireExactCellIDMatch
					)
				},
				"placement group": func() (string, error) {
					return selector.selectCellForPlacementGroup(ctx, shardedZoneID)
				},
			}
			if testCase.selectionPolicy == firstInConfig {
				// Filesystems have no other selection policy.
				selections["filesystem"] = func() (string, error) {
					return selector.selectCellForFilesystem(shardedZoneID, "folder")
				}
			}

			for resource, selectCell := range selections {
				cellID, err := selectCell()
				if len(testCase.expectedCellID) == 0 {
					require.True(t, zones.IsDisabledError(err), "%v: %v", resource, err)
					continue
				}

				require.NoError(t, err, resource)
				require.Equal(t, testCase.expectedCellID, cellID, resource)
			}

			// Other zones are not affected.
			cellID, err := selector.selectCellForPlacementGroup(ctx, otherZoneID)
			require.NoError(t, err)
			require.Equal(t, otherZoneID, cellID)
		})
	}
}

// The cell of a local disk is looked for only among available cells.
func TestCellSelectorDoesNotQueryDisabledCellForLocalDisk(t *testing.T) {
	ctx := newContext()
	zonePolicy := newZonePolicy(cellID2)
	nbsFactory := nbs_mocks.NewFactoryMock()
	client := nbs_mocks.NewClientMock()
	selector := cellSelector{
		config: newCellsConfig(
			cells_config.CellSelectionPolicy_FIRST_IN_CONFIG,
		),
		zonePolicy: zonePolicy,
		nbsFactory: nbsFactory,
	}

	nbsFactory.On("GetClient", mock.Anything, cellID1).
		Return(client, nil).Once()
	client.On("QueryAvailableStorage", mock.Anything, []string{"agent"}).
		Return([]nbs.AvailableStorageInfo{{
			AgentID:    "agent",
			ChunkSize:  4096,
			ChunkCount: 10,
		}}, nil).Once()

	selected, err := selector.SelectCellForLocalDisk(
		ctx,
		shardedZoneID,
		[]string{"agent"},
	)
	require.NoError(t, err)
	require.Equal(t, client, selected)
	mock.AssertExpectationsForObjects(t, nbsFactory, client)
}

// Resources of a disabled cell are resolved, even when the cell is already
// removed from the config and its zone can't be checked. A placement
// constraint that points to such a cell is not relaxed.
func TestCellSelectorResolvesDisabledCell(t *testing.T) {
	policy := cells_config.CellSelectionPolicy_FIRST_IN_CONFIG
	selector := cellSelector{
		config: &cells_config.CellsConfig{
			Cells: map[string]*cells_config.ZoneCells{
				shardedZoneID: {Cells: []string{cellID1}},
			},
			CellSelectionPolicy: &policy,
		},
		zonePolicy: newZonePolicy(cellID2, otherZoneID),
	}

	// The cell is removed from the config of its zone, and the zone without
	// cells is absent from the config as a whole: their resources can't be
	// checked against the config, callers tell that by IsCellDisabled.
	require.False(t, selector.ZoneContainsCell(shardedZoneID, cellID2))
	require.True(t, selector.IsCellDisabled(cellID2))
	require.True(t, selector.IsCellDisabled(otherZoneID))
	require.False(t, selector.IsCellDisabled(cellID1))

	cells, err := selector.ResolveCells(otherZoneID)
	require.NoError(t, err)
	require.Equal(t, []string{otherZoneID}, cells)

	// The requested cell is returned as is; its client factory fails.
	cellID, err := selector.selectCellForDisk(
		newContext(),
		cellID2,
		"folder",
		types.DiskKind_DISK_KIND_SSD,
		true, // requireExactCellIDMatch
	)
	require.NoError(t, err)
	require.Equal(t, cellID2, cellID)

	// An ID that is neither disabled nor known to the config is rejected.
	_, err = selector.ResolveCells("zone-c")
	require.Error(t, err)
}

// A zone, whose cells are not available, is disabled only if all of them
// are disabled.
func TestCellSelectorFailsWithUnavailableCells(t *testing.T) {
	ctx := newContext()
	selector := cellSelector{
		config: newCellsConfig(
			cells_config.CellSelectionPolicy_FIRST_IN_CONFIG,
		),
		zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones:            []string{cellID1},
			UnavailableZones: []string{cellID2},
		}),
	}

	_, err := selector.selectCellForPlacementGroup(ctx, shardedZoneID)
	require.True(t, zones.IsZoneError(err), "%v", err)
	require.False(t, zones.IsDisabledError(err), "%v", err)

	// Resources of a temporarily unavailable cell are still checked against
	// the config: the cell is expected to stay there.
	require.True(t, selector.ZoneContainsCell(shardedZoneID, cellID2))
	require.False(t, selector.ZoneContainsCell(otherZoneID, cellID2))
}
