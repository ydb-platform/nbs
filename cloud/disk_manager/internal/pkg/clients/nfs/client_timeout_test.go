package nfs

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/filestore/public/api/protos"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
)

////////////////////////////////////////////////////////////////////////////////

const (
	testDefaultTimeout  = 10 * time.Second
	testExtendedTimeout = 2 * time.Minute
)

////////////////////////////////////////////////////////////////////////////////

type recordingFileStoreClient struct {
	nfs_client.ClientIface
	createCtx context.Context
	deleteCtx context.Context
	infoCtx   context.Context
	resizeCtx context.Context
	actionCtx context.Context
}

func (c *recordingFileStoreClient) ExecuteAction(
	ctx context.Context,
	_ *protos.TExecuteActionRequest,
) (*protos.TExecuteActionResponse, error) {

	c.actionCtx = ctx
	return &protos.TExecuteActionResponse{Output: []byte("{}")}, nil
}

func (c *recordingFileStoreClient) CreateFileStore(
	ctx context.Context,
	_ *protos.TCreateFileStoreRequest,
) (*protos.TCreateFileStoreResponse, error) {

	c.createCtx = ctx
	return &protos.TCreateFileStoreResponse{}, nil
}

func (c *recordingFileStoreClient) DestroyFileStore(
	ctx context.Context,
	_ *protos.TDestroyFileStoreRequest,
) (*protos.TDestroyFileStoreResponse, error) {

	c.deleteCtx = ctx
	return &protos.TDestroyFileStoreResponse{}, nil
}

func (c *recordingFileStoreClient) GetFileStoreInfo(
	ctx context.Context,
	_ *protos.TGetFileStoreInfoRequest,
) (*protos.TGetFileStoreInfoResponse, error) {

	c.infoCtx = ctx
	return &protos.TGetFileStoreInfoResponse{
		FileStore: &protos.TFileStore{BlockSize: 4096, ConfigVersion: 7},
	}, nil
}

func (c *recordingFileStoreClient) ResizeFileStore(
	ctx context.Context,
	_ *protos.TResizeFileStoreRequest,
) (*protos.TResizeFileStoreResponse, error) {

	c.resizeCtx = ctx
	return &protos.TResizeFileStoreResponse{}, nil
}

////////////////////////////////////////////////////////////////////////////////

func newControlTimeoutTestClient() (*client, *recordingFileStoreClient) {
	recording := &recordingFileStoreClient{}
	durable := nfs_client.NewDurableClient(
		recording,
		&nfs_client.DurableClientOpts{Timeout: durationPtr(testDefaultTimeout)},
		nfs_client.NewStderrLog(nfs_client.LOG_ERROR),
	)
	clientMetrics := client_metrics.NewClientMetrics(metrics.NewEmptyRegistry())
	return &client{
		nfs:                             &nfs_client.Client{Impl: durable},
		metrics:                         clientMetrics,
		filestoreControlRequestsTimeout: testExtendedTimeout,
	}, recording
}

func durationPtr(value time.Duration) *time.Duration {
	return &value
}

func requireRequestDeadline(
	t *testing.T,
	ctx context.Context,
	started time.Time,
	finished time.Time,
	timeout time.Duration,
) {

	t.Helper()
	require.NotNil(t, ctx)
	deadline, ok := ctx.Deadline()
	require.True(t, ok, "request context has no deadline")
	require.False(t, deadline.Before(started.Add(timeout)))
	require.False(t, deadline.After(finished.Add(timeout)))
}

////////////////////////////////////////////////////////////////////////////////

func TestCreateUsesControlRequestTimeout(t *testing.T) {
	c, recording := newControlTimeoutTestClient()
	started := time.Now()
	err := c.Create(
		context.Background(),
		"fs-1",
		CreateFilesystemParams{
			BlockSize:   4096,
			BlocksCount: 2,
			Kind:        types.FilesystemKind_FILESYSTEM_KIND_SSD,
		},
	)
	finished := time.Now()
	require.NoError(t, err)
	requireRequestDeadline(
		t,
		recording.createCtx,
		started,
		finished,
		testExtendedTimeout,
	)
}

func TestDeleteUsesControlRequestTimeout(t *testing.T) {
	c, recording := newControlTimeoutTestClient()
	started := time.Now()
	err := c.Delete(context.Background(), "fs-1", false)
	finished := time.Now()
	require.NoError(t, err)
	requireRequestDeadline(
		t,
		recording.deleteCtx,
		started,
		finished,
		testExtendedTimeout,
	)
}

func TestResizeUsesControlRequestTimeout(t *testing.T) {
	c, recording := newControlTimeoutTestClient()
	started := time.Now()
	err := c.Resize(context.Background(), "fs-1", 8192)
	finished := time.Now()
	require.NoError(t, err)
	requireRequestDeadline(
		t,
		recording.infoCtx,
		started,
		finished,
		testDefaultTimeout,
	)
	requireRequestDeadline(
		t,
		recording.resizeCtx,
		started,
		finished,
		testExtendedTimeout,
	)
}

func TestGetFileSystemTopologyUsesControlRequestTimeout(t *testing.T) {
	c, recording := newControlTimeoutTestClient()
	started := time.Now()
	_, err := c.GetFileSystemTopology(context.Background(), "fs-1")
	finished := time.Now()
	require.NoError(t, err)
	requireRequestDeadline(
		t,
		recording.actionCtx,
		started,
		finished,
		testExtendedTimeout,
	)
}

func TestGetStorageStatsUsesDefaultTimeout(t *testing.T) {
	c, recording := newControlTimeoutTestClient()
	started := time.Now()
	_, err := c.GetStorageStats(context.Background(), "fs-1")
	finished := time.Now()
	require.NoError(t, err)
	requireRequestDeadline(
		t,
		recording.actionCtx,
		started,
		finished,
		testDefaultTimeout,
	)
}
