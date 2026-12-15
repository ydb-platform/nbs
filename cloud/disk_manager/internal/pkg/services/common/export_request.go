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

// Rejects an export request with the gRPC code InvalidArgument. The details
// are the same as in common.NewInvalidArgumentError, but that error reaches
// the client as Unknown, which Compute retries.
func NewExportInvalidArgumentError(
	format string,
	args ...interface{},
) error {

	message := fmt.Sprintf(format, args...)
	return errors.NewDetailedError(
		&statusError{
			err:    errors.NewNonRetriableErrorf("%s", message),
			status: grpc_status.New(grpc_codes.InvalidArgument, message),
		},
		&errors.ErrorDetails{
			Code:     codes.InvalidArgument,
			Message:  message,
			Internal: true,
		},
	)
}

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

////////////////////////////////////////////////////////////////////////////////

// Checks the destination and the decryption info of an export request and
// returns the parsed endpoint. Each error names what is wrong, so that the
// client can fix the request.
func ParseExportDestination(
	dst *api.ExportDestination,
	info *api.DecryptionInfo,
) (*url.URL, error) {

	if dst.GetBucket() == "" {
		return nil, NewExportInvalidArgumentError(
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

	return nil, NewExportInvalidArgumentError(
		"invalid S3 endpoint: %v",
		reason,
	)
}
