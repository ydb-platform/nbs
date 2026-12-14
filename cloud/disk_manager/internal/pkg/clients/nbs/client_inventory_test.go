package nbs

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func newInventoryTestClient(
	t *testing.T,
) (context.Context, TestingClient, *blockStoreServiceMock) {

	t.Helper()
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	service, endpoint := startBlockStoreServiceMock(t)
	c, err := NewTestingClient(ctx, testZoneID, &nbs_config.ClientConfig{
		Zones: map[string]*nbs_config.Zone{
			testZoneID: {Endpoints: []string{endpoint}},
		},
		Insecure: proto.Bool(true),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Close())
	})
	return ctx, c, service
}

func TestClientDescribeMetadata(t *testing.T) {
	methods := []struct {
		name  string
		exact bool
	}{
		{name: "Describe"},
		{name: "DescribeExact", exact: true},
	}
	for _, method := range methods {
		t.Run(method.name, func(t *testing.T) {
			ctx, c, service := newInventoryTestClient(t)
			physicalDiskID := "disk"
			if !method.exact {
				physicalDiskID = "disk-copy"
			}
			service.On("DescribeVolume", mock.Anything, mock.MatchedBy(
				func(req *protos.TDescribeVolumeRequest) bool {
					return req.GetDiskId() == "disk" &&
						req.GetHeaders().GetExactDiskIdMatch() == method.exact
				},
			)).Return(&protos.TDescribeVolumeResponse{
				Volume: &protos.TVolume{
					DiskId:               physicalDiskID,
					BlockSize:            4096,
					BlocksCount:          1024,
					StorageMediaKind:     core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
					CloudId:              "cloud",
					FolderId:             "folder",
					BaseDiskId:           "base",
					BaseDiskCheckpointId: "checkpoint",
					IsFillFinished:       true,
					IsSystem:             true,
					CreationTs:           1_700_000_000_123_456,
				},
			}, nil).Once()

			var params DiskParams
			var err error
			if method.exact {
				params, err = c.DescribeExact(ctx, "disk")
			} else {
				params, err = c.Describe(ctx, "disk")
			}
			require.NoError(t, err)
			require.Equal(t, DiskParams{
				DiskID:               physicalDiskID,
				BlockSize:            4096,
				BlocksCount:          1024,
				Kind:                 types.DiskKind_DISK_KIND_SSD,
				CloudID:              "cloud",
				FolderID:             "folder",
				BaseDiskID:           "base",
				IsFillFinished:       true,
				IsSystem:             true,
				BaseDiskCheckpointID: "checkpoint",
				CreationTs:           1_700_000_000_123_456,
			}, params)
			service.AssertNumberOfCalls(t, "DescribeVolume", 1)
		})
	}
}

func TestClientDescribeErrors(t *testing.T) {
	methods := []struct {
		name  string
		exact bool
	}{
		{name: "Describe"},
		{name: "DescribeExact", exact: true},
	}
	testCases := []struct {
		name     string
		code     uint32
		notFound bool
	}{
		{name: "not found", code: nbs_client.E_NOT_FOUND, notFound: true},
		{name: "invalid argument", code: nbs_client.E_ARGUMENT},
	}
	for _, method := range methods {
		for _, tc := range testCases {
			t.Run(method.name+"/"+tc.name, func(t *testing.T) {
				ctx, c, service := newInventoryTestClient(t)
				service.On("DescribeVolume", mock.Anything, mock.MatchedBy(
					func(req *protos.TDescribeVolumeRequest) bool {
						return req.GetDiskId() == "disk" &&
							req.GetHeaders().GetExactDiskIdMatch() == method.exact
					},
				)).Return(&protos.TDescribeVolumeResponse{
					Error: &core_protos.TError{Code: tc.code, Message: tc.name},
				}, nil).Once()

				var params DiskParams
				var err error
				if method.exact {
					params, err = c.DescribeExact(ctx, "disk")
				} else {
					params, err = c.Describe(ctx, "disk")
				}
				require.Error(t, err)
				require.Equal(t, DiskParams{}, params)
				require.Equal(t, tc.notFound, IsNotFoundError(err))
				var clientErr *nbs_client.ClientError
				require.ErrorAs(t, err, &clientErr)
				require.Equal(t, tc.code, clientErr.Code)
				service.AssertNumberOfCalls(t, "DescribeVolume", 1)
			})
		}
	}
}
