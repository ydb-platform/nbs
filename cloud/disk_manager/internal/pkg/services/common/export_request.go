package common

import (
	"fmt"
	"net/url"
	"strings"

	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Compute reads ErrorDetails from the gRPC status, and DetailedError does not
// put its details there, so the status gets them here.
func newExportInvalidArgumentError(message string, internal bool) error {
	status, err := grpc_status.New(
		grpc_codes.InvalidArgument,
		message,
	).WithDetails(&api.ErrorDetails{
		Code:     codes.InvalidArgument,
		Message:  message,
		Internal: internal,
	})
	if err != nil {
		return fmt.Errorf(
			"failed to add details to error %q: %w",
			message,
			err,
		)
	}

	return errors.NewDetailedError(
		status.Err(),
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

	return newExportInvalidArgumentError(
		fmt.Sprintf(format, args...),
		true, // internal
	)
}

// Rejects an export request because of the destination that the user gave.
// Compute finishes the export with InvalidArgument and shows the message.
func NewExportPublicInvalidArgumentError(
	format string,
	args ...interface{},
) error {

	return newExportInvalidArgumentError(
		fmt.Sprintf(format, args...),
		false, // internal
	)
}

////////////////////////////////////////////////////////////////////////////////

func hasHTTPScheme(value string) bool {
	for _, prefix := range []string{"https://", "http://"} {
		if len(value) >= len(prefix) &&
			strings.EqualFold(value[:len(prefix)], prefix) {

			return true
		}
	}

	return false
}

// The message never repeats the endpoint, which may contain credentials.
func parseExportEndpoint(value string) (*url.URL, error) {
	endpoint, err := url.Parse(value)

	var reason string
	switch {
	case value == "":
		reason = "it is empty"
	// url.Parse reads "host:9000" as the scheme "host", and fails on
	// "10.0.0.1:9000", so the prefix is checked first.
	case !hasHTTPScheme(value):
		reason = "it must start with https:// or http://"
	case err != nil:
		reason = "it is not a valid URL"
	// "https://:9000" has the host ":9000" but no host name.
	case endpoint.Hostname() == "":
		reason = "it has no host"
	case endpoint.User != nil:
		reason = "it must not contain credentials"
	// "https://host?" has an empty query.
	case endpoint.RawQuery != "" || endpoint.ForceQuery:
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
// bucket and the endpoint are public, since the user gives them. A missing
// destination and errors in the decryption info are internal, since Compute
// fills them.
func ParseExportDestination(
	dst *api.ExportDestination,
	info *api.DecryptionInfo,
) (*url.URL, error) {

	if dst == nil {
		return nil, NewExportInvalidArgumentError("dst is required")
	}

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
