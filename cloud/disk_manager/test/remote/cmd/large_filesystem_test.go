package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	test_config "github.com/ydb-platform/nbs/cloud/disk_manager/test/remote/cmd/config"
	"google.golang.org/protobuf/proto"
)

////////////////////////////////////////////////////////////////////////////////

type retainedMetadataClient struct {
	internal_client.PrivateClient
}

func (retainedMetadataClient) ListFilesystems(
	ctx context.Context,
	req *api.ListFilesystemsRequest,
) (*api.ListFilesystemsResponse, error) {

	return &api.ListFilesystemsResponse{
		FilesystemIds: []string{largeFilesystemTestFilesystemID},
	}, nil
}

type filesystemProbe struct {
	nfs.Client
	exists bool
}

func (p filesystemProbe) FilesystemExists(
	ctx context.Context,
	filesystemID string,
) (bool, error) {

	return p.exists, nil
}

func newPeriodicTestRun() *testRun {
	return &testRun{
		privateClient: retainedMetadataClient{},
		nfsClient:     filesystemProbe{},
		testConfig: &test_config.TestConfig{
			PeriodicRunsEnabled: proto.Bool(true),
			LargeFilesystemTest: &test_config.LargeFilesystemTestConfig{
				CreateShardCount:    proto.Uint32(5000),
				ResizeShardCount:    proto.Uint32(25000),
				ShardAllocationUnit: proto.Uint64(4 << 40),
			},
		},
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestLargeFilesystemPeriodicDefaults(t *testing.T) {
	r := newPeriodicTestRun()
	err := validateLargeFilesystemTestConfig(r.testConfig)
	require.NoError(t, err)
}

func TestLargeFilesystemPeriodicRetainedMetadata(t *testing.T) {
	r := newPeriodicTestRun()
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorContains(t, err, "absent in Filestore")
}

func TestLargeFilesystemLiveAfterFailure(t *testing.T) {
	r := newPeriodicTestRun()
	r.nfsClient = filesystemProbe{exists: true}
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorContains(t, err, "live in Filestore")
}

func TestLargeFilesystemOneShotRetainedMetadata(t *testing.T) {
	r := newPeriodicTestRun()
	r.testConfig.PeriodicRunsEnabled = proto.Bool(false)
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorContains(t, err, "absent in Filestore")
}
