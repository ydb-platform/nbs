package zones

import (
	"slices"

	"github.com/golang/protobuf/proto"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"golang.org/x/exp/maps"
)

////////////////////////////////////////////////////////////////////////////////

// Returns a copy of config where every zone that is not available and is
// unknown to config is added as a zone with a single cell of the same ID.
// Without this, cell selection rejects such zones before any client call.
// The original config is not modified: other users of it, like cluster
// capacity collection, must not see these zones.
func (p *Policy) ExtendCellsConfig(
	config *cells_config.CellsConfig,
) *cells_config.CellsConfig {

	if config == nil {
		return nil
	}

	var missing []string
	for _, zoneID := range p.notAvailableZones() {
		if !isKnownToCellsConfig(config, zoneID) {
			missing = append(missing, zoneID)
		}
	}

	if len(missing) == 0 {
		return config
	}

	extended := proto.Clone(config).(*cells_config.CellsConfig)
	if extended.Cells == nil {
		extended.Cells = make(map[string]*cells_config.ZoneCells)
	}

	for _, zoneID := range missing {
		extended.Cells[zoneID] = &cells_config.ZoneCells{
			Cells: []string{zoneID},
		}
	}

	return extended
}

func isKnownToCellsConfig(
	config *cells_config.CellsConfig,
	id string,
) bool {

	for zoneID, zoneCells := range config.GetCells() {
		if zoneID == id ||
			slices.Contains(zoneCells.GetCells(), id) ||
			slices.Contains(maps.Values(zoneCells.GetDiskKindToDedicatedCell()), id) {

			return true
		}
	}

	return false
}
