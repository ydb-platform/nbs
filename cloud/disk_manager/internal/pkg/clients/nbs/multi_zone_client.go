package nbs

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/tracing"
)

////////////////////////////////////////////////////////////////////////////////

type multiZoneClient struct {
	srcZoneClient *client
	dstZoneClient *client
	metrics       client_metrics.Metrics
}

////////////////////////////////////////////////////////////////////////////////

func makeCreateVolumeOpts(
	volume *protos.TVolume,
	encryptionSpec *protos.TEncryptionSpec,
) *nbs_client.CreateVolumeOpts {

	return &nbs_client.CreateVolumeOpts{
		BlockSize:        volume.BlockSize,
		StorageMediaKind: volume.StorageMediaKind,
		CloudId:          volume.CloudId,
		FolderId:         volume.FolderId,
		TabletVersion:    volume.TabletVersion,
		PartitionsCount:  volume.PartitionsCount,
		IsSystem:         volume.IsSystem,
		ProjectId:        volume.ProjectId,
		ChannelsCount:    volume.ChannelsCount,
		EncryptionSpec:   encryptionSpec,
	}
}

func (c *multiZoneClient) Clone(
	ctx context.Context,
	diskID string,
	dstPlacementGroupID string,
	dstPlacementPartitionIndex uint32,
	fillGeneration uint64,
	baseDiskID string,
	tagsStr string,
) (err error) {

	defer c.metrics.StatRequest("Clone")(&err)

	// Clone uses one disk ID, so a same-cell call would target its source.
	if c.srcZoneClient.zoneID == c.dstZoneClient.zoneID {
		return errors.NewNonRetriableErrorf(
			"cloning disk %q within the same cell is not supported",
			diskID,
		)
	}

	ctx, span := tracing.StartSpan(
		ctx,
		"blockstore.Clone",
		tracing.WithAttributes(
			tracing.AttributeString("disk_id", diskID),
			tracing.AttributeString(
				"dst_placement_group_id",
				dstPlacementGroupID,
			),
			tracing.AttributeInt(
				"dst_placement_partition_index",
				int(dstPlacementPartitionIndex),
			),
			tracing.AttributeInt64("fill_generation", int64(fillGeneration)),
			tracing.AttributeString("base_disk_id", baseDiskID),
		),
	)
	defer span.End()

	err = c.clone(
		ctx,
		diskID,
		dstPlacementGroupID,
		dstPlacementPartitionIndex,
		fillGeneration,
		baseDiskID,
		tagsStr,
	)
	if err != nil {
		if isAbortedError(err) {
			logging.Error(
				ctx,
				"src disk cloning failed because there exists dst disk with outdated fill generation: %v",
				err,
			)

			err = c.deleteOutdatedDstDisk(ctx, diskID, fillGeneration)
			if err != nil {
				return err
			}

			return errors.NewRetriableErrorf(
				"retry src disk cloning after deleting dst disk with outdated fill generation",
			)
		}

		return err
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (c *multiZoneClient) deleteOutdatedDstDisk(
	ctx context.Context,
	diskID string,
	fillGeneration uint64,
) error {

	if fillGeneration > 1 {
		volume, err := c.dstZoneClient.describeVolume(ctx, diskID, false /* exactDiskIDMatch */)
		if IsNotFoundError(err) {
			return nil
		}

		if err != nil {
			return err
		}

		if volume.IsFillFinished {
			return errors.NewNonRetriableErrorf(
				"can't delete dst disk %v because filling is finished",
				diskID,
			)
		}

		deleter := &zoneDeleter{client: c.dstZoneClient}
		return deleter.DeleteWithFillGeneration(
			ctx,
			diskID,
			fillGeneration-1,
		)
	}

	return nil
}

func (c *multiZoneClient) clone(
	ctx context.Context,
	diskID string,
	dstPlacementGroupID string,
	dstPlacementPartitionIndex uint32,
	fillGeneration uint64,
	baseDiskID string,
	tagsStr string,
) (err error) {

	volume, err := c.srcZoneClient.describeVolume(ctx, diskID, false /* exactDiskIDMatch */)
	if err != nil {
		return err
	}

	opts := makeCreateVolumeOpts(
		volume,
		&protos.TEncryptionSpec{
			Mode: volume.EncryptionDesc.Mode,
			KeyParam: &protos.TEncryptionSpec_KeyHash{
				KeyHash: volume.EncryptionDesc.KeyHash,
			},
		},
	)
	opts.BaseDiskId = baseDiskID
	opts.BaseDiskCheckpointId = volume.BaseDiskCheckpointId
	opts.PlacementGroupId = dstPlacementGroupID
	opts.PlacementPartitionIndex = dstPlacementPartitionIndex
	// TODO: NBS-3679: provide these parameters correctly
	opts.StoragePoolName = ""
	opts.AgentIds = []string{}
	opts.FillGeneration = fillGeneration
	opts.TagsStr = tagsStr

	err = c.dstZoneClient.createVolume(
		ctx,
		volume.DiskId,
		volume.BlocksCount,
		opts,
	)
	if IsNotFoundError(err) {
		return errors.NewRetriableErrorf(
			"retry src disk cloning because dst disk is not found, it might be deleted because its fill generation is outdated",
		)
	}

	return err
}
