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

// Returned instead of a client of a zone that is not available.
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

// Tells whether err is caused by a zone that is not available, whatever its
// state is. Use it only where any such state is handled the same way.
func IsZoneError(err error) bool {
	var target *zoneError
	return errors.As(err, &target)
}

// Tells whether err is caused by a disabled zone. Only this state means that
// the resources of the zone are gone.
func IsDisabledError(err error) bool {
	var target *zoneError
	return errors.As(err, &target) && target.state == Disabled
}

// Tells whether err is caused by a temporarily unavailable zone. The
// resources of such a zone come back together with it.
func IsUnavailableError(err error) bool {
	var target *zoneError
	return errors.As(err, &target) && target.state == Unavailable
}
