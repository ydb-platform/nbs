package main

import (
	"context"
	"testing"
	"time"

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

	interval, err := largeFilesystemRunInterval(r.testConfig)
	require.NoError(t, err)
	require.Equal(t, time.Hour, interval)
}

func TestLargeFilesystemInvalidRunInterval(t *testing.T) {
	r := newPeriodicTestRun()
	r.testConfig.LargeFilesystemTest.RunInterval = proto.String("0s")
	err := validateLargeFilesystemTestConfig(r.testConfig)
	require.ErrorContains(t, err, "RunInterval")
}

func TestLargeFilesystemSkipDoesNotPostponeNextRun(t *testing.T) {
	r := newPeriodicTestRun()
	next := time.Now().Add(time.Hour)
	r.nextLargeFilesystemRun = next
	r.privateClient = nil
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorIs(t, err, errLargeFilesystemSkipped)
	require.Equal(t, next, r.nextLargeFilesystemRun)
}

func TestLargeFilesystemRetainedMetadataAfterRestart(t *testing.T) {
	r := newPeriodicTestRun()
	ctx := context.Background()
	start := time.Now()
	_, err := testCreateResizeDeleteLargeFilesystem(ctx, r)
	require.ErrorIs(t, err, errLargeFilesystemSkipped)
	require.False(t, r.nextLargeFilesystemRun.Before(start.Add(time.Hour)))

	// Persistent metadata must fail the next eligible attempt.
	r.nextLargeFilesystemRun = start
	_, err = testCreateResizeDeleteLargeFilesystem(ctx, r)
	require.ErrorContains(t, err, "absent in Filestore")
}

func TestLargeFilesystemLiveAfterFailure(t *testing.T) {
	r := newPeriodicTestRun()
	r.nfsClient = filesystemProbe{exists: true}
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorContains(t, err, "live in Filestore")
	require.True(t, r.nextLargeFilesystemRun.After(time.Now()))
}

func TestLargeFilesystemOneShotRetainedMetadata(t *testing.T) {
	r := newPeriodicTestRun()
	r.testConfig.PeriodicRunsEnabled = proto.Bool(false)
	_, err := testCreateResizeDeleteLargeFilesystem(context.Background(), r)
	require.ErrorContains(t, err, "absent in Filestore")
	require.True(t, r.nextLargeFilesystemRun.IsZero())
}
