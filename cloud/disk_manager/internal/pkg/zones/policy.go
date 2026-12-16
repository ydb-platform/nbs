package zones

import (
	"fmt"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
)

////////////////////////////////////////////////////////////////////////////////

type State int

const (
	Available State = iota
	// The zone will come back together with its resources.
	Unavailable
	// The zone is permanently unavailable: it will not come back, and its
	// resources are lost.
	Disabled
)

func (s State) String() string {
	switch s {
	case Available:
		return "available"
	case Unavailable:
		return "unavailable"
	case Disabled:
		return "disabled"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

////////////////////////////////////////////////////////////////////////////////

// Policy tells the state of a zone by its exact ID.
//
// The unit of the policy is a cell: the ID that is saved in the metadata of
// a resource and that client factories give clients by. A zone without cells
// is its own cell. A zone with cells is not disabled as a whole: each of its
// cells is listed separately, and the zone is left without available cells
// when all of them are disabled.
type Policy struct {
	disabled    map[string]bool
	unavailable map[string]bool
}

// A zone listed as both disabled and unavailable is disabled.
func (p *Policy) State(zoneID string) State {
	if p.disabled[zoneID] {
		return Disabled
	}

	if p.unavailable[zoneID] {
		return Unavailable
	}

	return Available
}

func (p *Policy) IsAvailable(zoneID string) bool {
	return p.State(zoneID) == Available
}

func (p *Policy) IsDisabled(zoneID string) bool {
	return p.State(zoneID) == Disabled
}

// Returns IDs of temporarily unavailable zones.
func (p *Policy) UnavailableZones() []string {
	zoneIDs := make([]string, 0, len(p.unavailable))
	for zoneID := range p.unavailable {
		if !p.disabled[zoneID] {
			zoneIDs = append(zoneIDs, zoneID)
		}
	}

	return zoneIDs
}

////////////////////////////////////////////////////////////////////////////////

func NewPolicy(config *server_config.DisabledZonesConfig) *Policy {
	p := &Policy{
		disabled:    make(map[string]bool),
		unavailable: make(map[string]bool),
	}

	for _, zoneID := range config.GetZones() {
		p.disabled[zoneID] = true
	}

	for _, zoneID := range config.GetUnavailableZones() {
		p.unavailable[zoneID] = true
	}

	return p
}
