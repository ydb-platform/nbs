package common

import (
	"fmt"
	"net/url"

	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// DetailedError reports the gRPC status of the error it wraps. statusError
// gives err a status; err keeps deciding whether the error is retried.
type statusError struct {
	err    error
	status *grpc_status.Status
}

func (e *statusError) Error() string {
	return e.err.Error()
}

// ErrorForTracing does not unwrap errors, so it needs the method here to omit
// the stack trace of err.
func (e *statusError) ErrorForTracing() string {
	return errors.ErrorForTracing(e.err)
}

func (e *statusError) Unwrap() error {
	return e.err
}

func (e *statusError) GRPCStatus() *grpc_status.Status {
	return e.status
}

// Compute reads ErrorDetails from the gRPC status, and DetailedError does not
// put its details there, so the status gets them here.
func newExportInvalidArgumentError(
	err error,
	message string,
	internal bool,
) error {

	status := grpc_status.New(grpc_codes.InvalidArgument, message)
	statusWithDetails, detailsErr := status.WithDetails(&api.ErrorDetails{
		Code:     codes.InvalidArgument,
		Message:  message,
		Internal: internal,
	})
	if detailsErr == nil {
		status = statusWithDetails
	}

	return errors.NewDetailedError(
		&statusError{err: err, status: status},
		&errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: internal,
		},
	)
}

// Rejects an export request because of a field that Compute fills. Compute
// finishes the export with an internal error and does not show the message.
func NewExportInvalidArgumentError(
	format string,
	args ...interface{},
) error {

	message := fmt.Sprintf(format, args...)
	return newExportInvalidArgumentError(
		errors.NewNonRetriableErrorf("%s", message),
		message,
		true, // internal
	)
}

// Rejects an export request because of the destination that the user gave.
// Compute finishes the export with InvalidArgument and shows the message.
func NewExportPublicInvalidArgumentError(
	format string,
	args ...interface{},
) error {

	message := fmt.Sprintf(format, args...)
	return newExportInvalidArgumentError(
		errors.NewSilentNonRetriableErrorf("%s", message),
		message,
		false, // internal
	)
}

////////////////////////////////////////////////////////////////////////////////

// The message never repeats the endpoint, which may contain credentials.
func parseExportEndpoint(value string) (*url.URL, error) {
	endpoint, err := url.Parse(value)

	var reason string
	switch {
	case value == "":
		reason = "it is empty"
	case err != nil:
		reason = "it is not a URL"
	// "host:9000" parses as the scheme "host" with an opaque part.
	case endpoint.Scheme == "" || endpoint.Opaque != "":
		reason = "it must start with https:// or http://"
	case endpoint.Scheme != "https" && endpoint.Scheme != "http":
		reason = fmt.Sprintf(
			"scheme %q is not supported, expected https or http",
			endpoint.Scheme,
		)
	// "https://:9000" has the host ":9000" but no host name.
	case endpoint.Hostname() == "":
		reason = "it has no host"
	case endpoint.User != nil:
		reason = "it must not contain credentials"
	case endpoint.RawQuery != "":
		reason = "it must not contain a query"
	case endpoint.Fragment != "":
		reason = "it must not contain a fragment"
	default:
		return endpoint, nil
	}

	return nil, NewExportPublicInvalidArgumentError(
		"invalid S3 endpoint: %v",
		reason,
	)
}

// Checks the destination and the decryption info of an export request and
// returns the parsed endpoint. Each error names what is wrong. Errors in the
// destination are public, since the user gives it. Errors in the decryption
// info are internal, since Compute fills it.
func ParseExportDestination(
	dst *api.ExportDestination,
	info *api.DecryptionInfo,
) (*url.URL, error) {

	if dst.GetBucket() == "" {
		return nil, NewExportPublicInvalidArgumentError(
			"destination bucket is required",
		)
	}

	endpoint, err := parseExportEndpoint(dst.GetEndpoint())
	if err != nil {
		return nil, err
	}

	if info != nil {
		if info.GetKekId() == "" {
			return nil, NewExportInvalidArgumentError(
				"decryption_info requires kek_id",
			)
		}

		if len(info.GetEncryptedDek()) == 0 {
			return nil, NewExportInvalidArgumentError(
				"decryption_info requires encrypted_dek",
			)
		}
	}

	return endpoint, nil
}
