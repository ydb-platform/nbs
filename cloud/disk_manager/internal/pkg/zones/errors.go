package zones

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type zoneError struct {
	zoneID string
	state  State
}

func (e *zoneError) Error() string {
	return fmt.Sprintf("zone %q is %v", e.zoneID, e.state)
}

// Returned by clients of zones that are not available.
func NewZoneError(zoneID string, state State) error {
	err := &zoneError{
		zoneID: zoneID,
		state:  state,
	}

	return errors.NewDetailedError(
		errors.NewNonRetriableError(err),
		&errors.ErrorDetails{
			Code:     codes.Aborted,
			Message:  err.Error(),
			Internal: true,
		},
	)
}

func IsZoneError(err error) bool {
	var target *zoneError
	return errors.As(err, &target)
}

// Returns the state of the zone that caused a zone error.
func ZoneErrorState(err error) (State, bool) {
	var target *zoneError
	if !errors.As(err, &target) {
		return Available, false
	}

	return target.state, true
}
