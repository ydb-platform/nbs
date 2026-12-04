package zones

import (
	"fmt"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
)

////////////////////////////////////////////////////////////////////////////////

type State int

const (
	Available State = iota
	// The zone will come back, its resources are kept.
	Unavailable
	// The zone is gone for good together with its resources.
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

// Policy tells the state of a zone by its exact ID. A zone and its cells are
// different IDs, so each of them has to be listed separately.
type Policy struct {
	disabled    map[string]struct{}
	unavailable map[string]struct{}
}

func NewPolicy(config *server_config.DisabledZonesConfig) *Policy {
	p := &Policy{
		disabled:    make(map[string]struct{}),
		unavailable: make(map[string]struct{}),
	}

	for _, zoneID := range config.GetZones() {
		p.disabled[zoneID] = struct{}{}
	}

	for _, zoneID := range config.GetUnavailableZones() {
		if _, ok := p.disabled[zoneID]; !ok {
			p.unavailable[zoneID] = struct{}{}
		}
	}

	return p
}

// Nil policy treats every zone as available.
func (p *Policy) State(zoneID string) State {
	if p == nil {
		return Available
	}

	if _, ok := p.disabled[zoneID]; ok {
		return Disabled
	}

	if _, ok := p.unavailable[zoneID]; ok {
		return Unavailable
	}

	return Available
}

func (p *Policy) IsAvailable(zoneID string) bool {
	return p.State(zoneID) == Available
}

func (p *Policy) AllAvailable() bool {
	return p == nil || len(p.disabled)+len(p.unavailable) == 0
}

// Returns IDs of all zones that are not available.
func (p *Policy) notAvailableZones() []string {
	if p == nil {
		return nil
	}

	zoneIDs := make([]string, 0, len(p.disabled)+len(p.unavailable))
	for zoneID := range p.disabled {
		zoneIDs = append(zoneIDs, zoneID)
	}
	for zoneID := range p.unavailable {
		zoneIDs = append(zoneIDs, zoneID)
	}

	return zoneIDs
}

// Returns IDs of temporarily unavailable zones.
func (p *Policy) unavailableZones() []string {
	if p == nil {
		return nil
	}

	zoneIDs := make([]string, 0, len(p.unavailable))
	for zoneID := range p.unavailable {
		zoneIDs = append(zoneIDs, zoneID)
	}

	return zoneIDs
}
