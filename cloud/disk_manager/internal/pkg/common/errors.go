package common

import (
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	tasks_protos "github.com/ydb-platform/nbs/cloud/tasks/common/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func NewNonRetriableAbortedError(format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)
	return errors.NewDetailedError(
		errors.NewNonRetriableErrorf("%s", message),
		&errors.ErrorDetails{
			Code:     codes.Aborted,
			Message:  message,
			Internal: true,
		},
	)
}

type DisabledZoneError struct{ message string }

func (e *DisabledZoneError) Error() string        { return e.message }
func (e *DisabledZoneError) Is(target error) bool { _, ok := target.(*DisabledZoneError); return ok }
func NewDisabledZoneError(format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)
	return errors.NewDetailedError(errors.NewNonRetriableError(&DisabledZoneError{message: message}), &errors.ErrorDetails{Code: codes.Aborted, Message: message, Internal: true, Reason: tasks_protos.ErrorDetails_DISABLED_ZONE})
}
func IsDisabledZoneError(err error) bool {
	if errors.Is(err, &DisabledZoneError{}) {
		return true
	}
	var detailed *errors.DetailedError
	return errors.As(err, &detailed) && detailed.Details.GetReason() == tasks_protos.ErrorDetails_DISABLED_ZONE
}

func NewInvalidArgumentError(format string, args ...interface{}) error {
	message := fmt.Sprintf(format, args...)

	return errors.NewDetailedError(
		errors.NewNonRetriableErrorf(message),
		&errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: true,
		},
	)
}
