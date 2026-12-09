package nfs

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestFilesystemExists(t *testing.T) {
	ctx := context.Background()
	sdk := nfs_mocks.NewClientInterfaceMock()
	c := &client{
		nfs:     sdk,
		metrics: client_metrics.NewClientMetrics(metrics.NewEmptyRegistry()),
	}

	sdk.On("GetFileStoreInfo", ctx, "live").Return(&protos.TFileStore{}, nil)
	exists, err := c.FilesystemExists(ctx, "live")
	require.NoError(t, err)
	require.True(t, exists)

	sdk.On("GetFileStoreInfo", ctx, "deleted").Return(
		nil,
		&nfs_client.ClientError{Code: nfs_client.E_NOT_FOUND},
	)
	exists, err = c.FilesystemExists(ctx, "deleted")
	require.NoError(t, err)
	require.False(t, exists)

	sdk.On("GetFileStoreInfo", ctx, "unknown").Return(
		nil,
		context.DeadlineExceeded,
	)
	_, err = c.FilesystemExists(ctx, "unknown")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	sdk.AssertExpectations(t)
}
