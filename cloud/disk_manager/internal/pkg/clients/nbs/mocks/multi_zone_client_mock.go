package mocks

import (
	"context"

	"github.com/stretchr/testify/mock"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
)

////////////////////////////////////////////////////////////////////////////////

type MultiZoneClientMock struct {
	mock.Mock
}

func (c *MultiZoneClientMock) Clone(
	ctx context.Context,
	diskID string,
	dstPlacementGroupID string,
	dstPlacementPartitionIndex uint32,
	fillGeneration uint64,
	baseDiskID string,
	tagsStr string,
) error {

	return c.Called(
		ctx,
		diskID,
		dstPlacementGroupID,
		dstPlacementPartitionIndex,
		fillGeneration,
		baseDiskID,
		tagsStr,
	).Error(0)
}

func (c *MultiZoneClientMock) CreateVolumeLinkTarget(
	ctx context.Context,
	saveState func() error,
	link nbs.VolumeLink,
	params nbs.VolumeLinkTargetParams,
) error {

	return c.Called(ctx, saveState, link, params).Error(0)
}

var _ nbs.MultiZoneClient = (*MultiZoneClientMock)(nil)
