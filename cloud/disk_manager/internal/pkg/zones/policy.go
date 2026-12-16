package zones

import (
	"fmt"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
)

////////////////////////////////////////////////////////////////////////////////

type State int

const (
	Available State = iota
	// The zone is permanently unavailable: it will not come back, and its
	// resources are lost.
	Disabled
)

func (s State) String() string {
	switch s {
	case Available:
		return "available"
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
	disabled map[string]bool
}

func (p *Policy) State(zoneID string) State {
	if p.disabled[zoneID] {
		return Disabled
	}

	return Available
}

func (p *Policy) IsAvailable(zoneID string) bool {
	return p.State(zoneID) == Available
}

func (p *Policy) IsDisabled(zoneID string) bool {
	return p.State(zoneID) == Disabled
}

////////////////////////////////////////////////////////////////////////////////

func NewPolicy(config *server_config.DisabledZonesConfig) *Policy {
	p := &Policy{
		disabled: make(map[string]bool),
	}

	for _, zoneID := range config.GetZones() {
		p.disabled[zoneID] = true
	}

	return p
}
