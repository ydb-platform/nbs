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

// The client gets InvalidArgument rather than Unknown, which Compute retries.
func TestExportInvalidArgumentErrorHasGRPCCode(t *testing.T) {
	err := NewExportInvalidArgumentError("invalid %v", "S3 endpoint")

	status := grpc_status.Convert(err)
	require.Equal(t, grpc_codes.InvalidArgument, status.Code())
	require.Equal(t, "invalid S3 endpoint", status.Message())

	// Neither the facade nor the task runner retries it.
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
	require.False(t, errors.CanRetry(err))

	var detailed *errors.DetailedError
	require.True(t, errors.As(err, &detailed))
	require.EqualValues(t, codes.InvalidArgument, detailed.Details.Code)
	require.Equal(t, "invalid S3 endpoint", detailed.Details.Message)
	require.True(t, detailed.Details.Internal)

	// Tracing gets the message without the stack trace.
	tracing := errors.ErrorForTracing(err)
	require.Contains(t, tracing, "invalid S3 endpoint")
	require.NotContains(t, tracing, "goroutine")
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
		noBucket bool
		info     *api.DecryptionInfo
		message  string
	}{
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
			message:  "invalid S3 endpoint: it is not a URL",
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
			endpoint: "s3://bucket",
			message:  `invalid S3 endpoint: scheme "s3" is not supported, expected https or http`,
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
			endpoint: "https://storage.example.com#fragment",
			message:  "invalid S3 endpoint: it must not contain a fragment",
		},
		{
			endpoint: "https://storage.example.com",
			info:     &api.DecryptionInfo{EncryptedDek: []byte("dek")},
			message:  "decryption_info requires kek_id",
		},
		{
			endpoint: "https://storage.example.com",
			info:     &api.DecryptionInfo{KekId: "kek"},
			message:  "decryption_info requires encrypted_dek",
		},
	} {
		t.Run(tc.message, func(t *testing.T) {
			bucket := "bucket"
			if tc.noBucket {
				bucket = ""
			}

			_, err := ParseExportDestination(
				&api.ExportDestination{Endpoint: tc.endpoint, Bucket: bucket},
				tc.info,
			)
			status := grpc_status.Convert(err)
			require.Equal(t, grpc_codes.InvalidArgument, status.Code())
			require.Equal(t, tc.message, status.Message())
			require.NotContains(t, status.Message(), "secret")
		})
	}
}
