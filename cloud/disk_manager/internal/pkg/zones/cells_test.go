package zones

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
)

////////////////////////////////////////////////////////////////////////////////

func newCellsConfig() *cells_config.CellsConfig {
	return &cells_config.CellsConfig{
		Cells: map[string]*cells_config.ZoneCells{
			"zone-a": {Cells: []string{"zone-a"}},
			"zone-f": {Cells: []string{"zone-f-shard0"}},
			"zone-k": {
				Cells:                   []string{"zone-k"},
				DiskKindToDedicatedCell: map[string]string{"ssd": "zone-k-ssd"},
			},
		},
	}
}

func TestExtendCellsConfigAddsUnknownZone(t *testing.T) {
	config := newCellsConfig()
	original := proto.Clone(config)

	extended := newPolicy("zone-b").ExtendCellsConfig(config)

	require.Equal(t, []string{"zone-b"}, extended.GetCells()["zone-b"].GetCells())
	require.Len(t, extended.GetCells(), 4)
	// The shared config is not modified.
	require.True(t, proto.Equal(original, config))
}

func TestExtendCellsConfigKeepsKnownIDs(t *testing.T) {
	config := newCellsConfig()

	for _, id := range []string{"zone-a", "zone-f", "zone-f-shard0", "zone-k-ssd"} {
		t.Run(id, func(t *testing.T) {
			extended := newPolicy(id).ExtendCellsConfig(config)
			require.Same(t, config, extended)
		})
	}
}

func TestExtendCellsConfigWithoutCellsConfig(t *testing.T) {
	require.Nil(t, newPolicy("zone-b").ExtendCellsConfig(nil))
}

func TestExtendCellsConfigWithEmptyPolicy(t *testing.T) {
	config := newCellsConfig()
	require.Same(t, config, NewPolicy(nil).ExtendCellsConfig(config))
}
