package common

import (
	"fmt"
	"net/url"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
)

////////////////////////////////////////////////////////////////////////////////

// Checks the destination and the decryption info of an export request and
// returns the parsed endpoint. Each error names what is wrong, so that the
// client can fix the request.
func ParseExportDestination(
	dst *api.ExportDestination,
	info *api.DecryptionInfo,
) (*url.URL, error) {

	if dst.GetBucket() == "" {
		return nil, internal_common.NewInvalidArgumentError(
			"destination bucket is required",
		)
	}

	endpoint, err := parseExportEndpoint(dst.GetEndpoint())
	if err != nil {
		return nil, err
	}

	if info != nil {
		if info.GetKekId() == "" {
			return nil, internal_common.NewInvalidArgumentError(
				"decryption_info requires kek_id",
			)
		}

		if len(info.GetEncryptedDek()) == 0 {
			return nil, internal_common.NewInvalidArgumentError(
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
	case endpoint.Host == "":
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

	return nil, internal_common.NewInvalidArgumentError(
		"invalid S3 endpoint: %v",
		reason,
	)
}
