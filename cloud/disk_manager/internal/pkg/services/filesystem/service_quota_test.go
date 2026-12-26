package filesystem

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestFilesystemServiceGetAndListQuotas(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()
	nfsFactory := nfs_mocks.NewFactoryMock()
	nfsClient := nfs_mocks.NewClientMock()

	s := &service{
		factory:         nfsFactory,
		resourceStorage: storage,
	}

	filesystemID := &disk_manager.FilesystemId{
		ZoneId:       "zone",
		FilesystemId: "filesystem",
	}

	storage.On("GetFilesystemMeta", ctx, "filesystem").Return(
		&resources.FilesystemMeta{
			ID:     "filesystem",
			ZoneID: "zone",
		},
		nil,
	)
	nfsFactory.On("NewClient", ctx, "zone").Return(nfsClient, nil)
	nfsClient.On("ListQuotas", ctx, "filesystem").Return(
		[]nfs.Quota{
			{
				QuotaID:   1,
				Name:      "quota",
				MaxBytes:  1024,
				MaxNodes:  10,
				UsedBytes: 512,
				UsedNodes: 5,
			},
		},
		nil,
	)
	nfsClient.On("Close").Return(nil)

	expected := &disk_manager.Quota{
		QuotaId:   "quota",
		MaxBytes:  1024,
		MaxNodes:  10,
		UsedBytes: 512,
		UsedNodes: 5,
	}

	response, err := s.ListQuotas(
		ctx,
		&disk_manager.ListQuotasRequest{FilesystemId: filesystemID},
	)
	require.NoError(t, err)
	require.Len(t, response.Quotas, 1)
	require.True(t, proto.Equal(expected, response.Quotas[0]))

	quota, err := s.GetQuota(
		ctx,
		&disk_manager.GetQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "quota",
		},
	)
	require.NoError(t, err)
	require.True(t, proto.Equal(expected, quota))

	_, err = s.GetQuota(
		ctx,
		&disk_manager.GetQuotaRequest{
			FilesystemId: filesystemID,
			QuotaId:      "other",
		},
	)
	require.ErrorContains(t, err, "no such quota")

	mock.AssertExpectationsForObjects(t, storage, nfsFactory, nfsClient)
}
