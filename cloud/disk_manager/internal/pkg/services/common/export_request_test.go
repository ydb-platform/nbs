package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

func requireExportError(
	t *testing.T,
	err error,
	message string,
	internal bool,
) {

	t.Helper()

	status := grpc_status.Convert(err)
	require.Equal(t, grpc_codes.InvalidArgument, status.Code())
	require.Equal(t, message, status.Message())

	// Compute reads these details.
	require.Len(t, status.Details(), 1)
	details, ok := status.Details()[0].(*api.ErrorDetails)
	require.True(t, ok)
	require.EqualValues(t, codes.InvalidArgument, details.Code)
	require.Equal(t, message, details.Message)
	require.Equal(t, internal, details.Internal)

	var detailed *errors.DetailedError
	require.True(t, errors.As(err, &detailed))
	require.EqualValues(t, codes.InvalidArgument, detailed.Details.Code)
	require.Equal(t, message, detailed.Details.Message)
	require.Equal(t, internal, detailed.Details.Internal)
}

////////////////////////////////////////////////////////////////////////////////

// Compute shows the message of a public error to the user and reports an
// internal one as an internal error. It does not retry either of them.
func TestExportInvalidArgumentErrorHasGRPCCodeAndDetails(t *testing.T) {
	for _, tc := range []struct {
		name     string
		newError func(string, ...interface{}) error
		internal bool
	}{
		{
			name:     "internal",
			newError: NewExportInvalidArgumentError,
			internal: true,
		},
		{
			name:     "public",
			newError: NewExportPublicInvalidArgumentError,
			internal: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.newError("invalid %v", "S3 endpoint")
			requireExportError(t, err, "invalid S3 endpoint", tc.internal)

			// The facade does not turn it into Unavailable.
			require.False(t, errors.CanRetry(err))

			require.Equal(t, !tc.internal, errors.IsPublic(err))
			require.Equal(t, !tc.internal, errors.IsSilent(err))

			// The log and the trace get the message without a stack trace.
			require.Contains(t, err.Error(), "invalid S3 endpoint")
			require.NotContains(t, err.Error(), "goroutine")
			tracing := errors.ErrorForTracing(err)
			require.Contains(t, tracing, "invalid S3 endpoint")
			require.NotContains(t, tracing, "goroutine")
		})
	}
}

func TestExportInvalidArgumentErrorKeepsPercentSigns(t *testing.T) {
	err := NewExportInvalidArgumentError("%v", "size 100% of quota")

	require.Equal(
		t,
		"size 100% of quota",
		grpc_status.Convert(err).Message(),
	)
	require.Contains(t, err.Error(), "size 100% of quota")
}

func TestParseExportDestinationAcceptsHTTPEndpoints(t *testing.T) {
	for _, value := range []string{
		"https://storage.example.com",
		"http://host:9000/path",
		"HTTPS://Host",
	} {
		t.Run(value, func(t *testing.T) {
			endpoint, err := ParseExportDestination(
				&api.ExportDestination{Endpoint: value, Bucket: "bucket"},
				&api.DecryptionInfo{KekId: "kek", EncryptedDek: []byte("dek")},
			)
			require.NoError(t, err)
			require.NotEmpty(t, endpoint.Host)
		})
	}
}

// The client learns what is wrong with the request, and the message never
// repeats the endpoint.
func TestParseExportDestinationNamesTheProblem(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		noDst    bool
		noBucket bool
		info     *api.DecryptionInfo
		message  string
		internal bool
	}{
		{
			noDst:    true,
			message:  "dst is required",
			internal: true,
		},
		{
			endpoint: "https://storage.example.com",
			noBucket: true,
			message:  "destination bucket is required",
		},
		{
			endpoint: "",
			message:  "invalid S3 endpoint: it is empty",
		},
		{
			endpoint: "http://[::1",
			message:  "invalid S3 endpoint: it is not a valid URL",
		},
		{
			endpoint: "storage.example.com",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "storage.example.com:9000",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "10.0.0.1:9000",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "[::1]:9000",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: " https://storage.example.com",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "s3://bucket",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "KEYID:/secret/path@storage.example.com",
			message:  "invalid S3 endpoint: it must start with https:// or http://",
		},
		{
			endpoint: "https://",
			message:  "invalid S3 endpoint: it has no host",
		},
		{
			endpoint: "https://:9000",
			message:  "invalid S3 endpoint: it has no host",
		},
		{
			endpoint: "https://user:secret@storage.example.com",
			message:  "invalid S3 endpoint: it must not contain credentials",
		},
		{
			endpoint: "https://storage.example.com?key=value",
			message:  "invalid S3 endpoint: it must not contain a query",
		},
		{
			endpoint: "https://storage.example.com?",
			message:  "invalid S3 endpoint: it must not contain a query",
		},
		{
			endpoint: "https://storage.example.com#fragment",
			message:  "invalid S3 endpoint: it must not contain a fragment",
		},
		{
			endpoint: "https://storage.example.com",
			info:     &api.DecryptionInfo{EncryptedDek: []byte("dek")},
			message:  "decryption_info requires kek_id",
			internal: true,
		},
		{
			endpoint: "https://storage.example.com",
			info:     &api.DecryptionInfo{KekId: "kek"},
			message:  "decryption_info requires encrypted_dek",
			internal: true,
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			dst := &api.ExportDestination{
				Endpoint: tc.endpoint,
				Bucket:   "bucket",
			}
			if tc.noDst {
				dst = nil
			}
			if tc.noBucket {
				dst.Bucket = ""
			}

			_, err := ParseExportDestination(dst, tc.info)
			requireExportError(t, err, tc.message, tc.internal)
			require.NotContains(t, err.Error(), "secret")
			require.NotContains(t, err.Error(), "KEYID")
		})
	}
}
