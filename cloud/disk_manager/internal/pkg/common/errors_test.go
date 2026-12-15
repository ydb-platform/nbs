package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// The client gets InvalidArgument rather than Unknown, which Compute retries.
func TestInvalidArgumentErrorHasGRPCCode(t *testing.T) {
	err := NewInvalidArgumentError("invalid %v", "S3 endpoint")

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
}

func TestInvalidArgumentErrorKeepsPercentSigns(t *testing.T) {
	err := NewInvalidArgumentError("%v", "size 100% of quota")

	require.Equal(
		t,
		"size 100% of quota",
		grpc_status.Convert(err).Message(),
	)
	require.Contains(t, err.Error(), "size 100% of quota")
}
