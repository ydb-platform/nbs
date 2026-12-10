package nbs

import (
	"context"

	storage_protos "github.com/ydb-platform/nbs/cloud/blockstore/libs/storage/protos"
	private_protos "github.com/ydb-platform/nbs/cloud/blockstore/private/api/protos"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/tracing"
)

////////////////////////////////////////////////////////////////////////////////

type VolumeLink struct {
	LeaderDiskID   string
	LeaderCellID   string
	FollowerDiskID string
	FollowerCellID string
}

type VolumeLinkStatus string

const (
	VolumeLinkStatusNone                   VolumeLinkStatus = "LINK_STATUS_NONE"
	VolumeLinkStatusNotFound               VolumeLinkStatus = "LINK_STATUS_NOT_FOUND"
	VolumeLinkStatusPreparing              VolumeLinkStatus = "LINK_STATUS_PREPARING"
	VolumeLinkStatusLeadershipTransferring VolumeLinkStatus = "LINK_STATUS_LEADERSHIP_TRANSFERRING"
	VolumeLinkStatusLeadershipTransferred  VolumeLinkStatus = "LINK_STATUS_LEADERSHIP_TRANSFERRED"
	VolumeLinkStatusCompleted              VolumeLinkStatus = "LINK_STATUS_COMPLETED"
	VolumeLinkStatusError                  VolumeLinkStatus = "LINK_STATUS_ERROR"
)

type VolumeLinkInfo struct {
	Status       VolumeLinkStatus
	LinkUUID     string
	ErrorMessage string
}

////////////////////////////////////////////////////////////////////////////////

func (l VolumeLink) Validate() error {
	if l.LeaderDiskID == "" || l.LeaderCellID == "" ||
		l.FollowerDiskID == "" || l.FollowerCellID == "" {

		return errors.NewNonRetriableErrorf(
			"volume link disk and cell IDs must be specified",
		)
	}

	if l.LeaderDiskID == l.FollowerDiskID &&
		l.LeaderCellID == l.FollowerCellID {

		return errors.NewNonRetriableErrorf(
			"volume link source and target must differ",
		)
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) validateVolumeLink(link VolumeLink) error {
	if err := link.Validate(); err != nil {
		return err
	}

	if link.LeaderCellID != c.zoneID {
		return errors.NewNonRetriableErrorf(
			"volume link leader %q is in cell %q, client is for cell %q",
			link.LeaderDiskID,
			link.LeaderCellID,
			c.zoneID,
		)
	}

	return nil
}

func (c *client) validateVolumeLinkFollower(link VolumeLink) error {
	if err := link.Validate(); err != nil {
		return err
	}

	if link.FollowerCellID != c.zoneID {
		return errors.NewNonRetriableErrorf(
			"volume link follower %q is in cell %q, client is for cell %q",
			link.FollowerDiskID,
			link.FollowerCellID,
			c.zoneID,
		)
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) CreateVolumeLink(
	ctx context.Context,
	link VolumeLink,
) (err error) {

	defer c.metrics.StatRequest("CreateVolumeLink")(&err)

	if err := c.validateVolumeLink(link); err != nil {
		return err
	}

	ctx, span := tracing.StartSpan(
		ctx,
		"blockstore.CreateVolumeLink",
		tracing.WithAttributes(
			tracing.AttributeString("disk_id", link.LeaderDiskID),
			tracing.AttributeString("leader_cell_id", link.LeaderCellID),
			tracing.AttributeString("follower_disk_id", link.FollowerDiskID),
			tracing.AttributeString("follower_cell_id", link.FollowerCellID),
		),
	)
	defer span.End()
	defer tracing.SetError(span, &err)

	return wrapError(c.nbs.CreateVolumeLink(
		c.withTimeoutHeader(ctx),
		link.LeaderDiskID,
		link.FollowerDiskID,
		link.FollowerCellID,
	))
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) GetVolumeLinkInfo(
	ctx context.Context,
	link VolumeLink,
) (info VolumeLinkInfo, err error) {

	defer c.metrics.StatRequest("GetVolumeLinkInfo")(&err)

	if err := c.validateVolumeLink(link); err != nil {
		return VolumeLinkInfo{}, err
	}

	response := &storage_protos.TGetLinkStatusResponse{}
	err = c.executeAction(
		ctx,
		"getlinkstatus",
		&storage_protos.TGetLinkStatusRequest{
			LeaderDiskId:   link.LeaderDiskID,
			LeaderCellId:   link.LeaderCellID,
			FollowerDiskId: link.FollowerDiskID,
			FollowerCellId: link.FollowerCellID,
		},
		response,
		true, // exactDiskIDMatch
	)
	if err != nil {
		return VolumeLinkInfo{}, err
	}

	return VolumeLinkInfo{
		Status:       VolumeLinkStatus(response.GetStatus().String()),
		LinkUUID:     response.GetLinkUUID(),
		ErrorMessage: response.GetErrorMessage(),
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) RemoveVolumeTags(
	ctx context.Context,
	diskID string,
	configVersion uint32,
	tags []string,
) (err error) {

	defer c.metrics.StatRequest("RemoveVolumeTags")(&err)

	// NBS treats zero as "use the latest version", which would drop the
	// precondition established by the caller's ownership check.
	if configVersion == 0 {
		return errors.NewNonRetriableErrorf("missing config version for %q", diskID)
	}

	err = c.executeAction(
		ctx,
		"ModifyTags",
		&private_protos.TModifyTagsRequest{
			DiskId:        diskID,
			ConfigVersion: configVersion,
			TagsToRemove:  tags,
		},
		&private_protos.TModifyTagsResponse{},
		true, // exactDiskIDMatch
	)
	if isAbortedError(err) {
		// The caller must read the new owner before retrying.
		return errors.NewRetriableError(err)
	}

	return err
}

////////////////////////////////////////////////////////////////////////////////

// Create a physical follower for the existing logical disk in DM.
func (c *multiZoneClient) CreateVolumeLinkTarget(
	ctx context.Context,
	saveState func() error,
	link VolumeLink,
	tagsStr string,
) (err error) {

	defer c.metrics.StatRequest("CreateVolumeLinkTarget")(&err)

	if err := c.srcZoneClient.validateVolumeLink(link); err != nil {
		return err
	}

	if saveState == nil {
		return errors.NewNonRetriableErrorf(
			"volume link state saver must be specified",
		)
	}

	if err := c.dstZoneClient.validateVolumeLinkFollower(link); err != nil {
		return err
	}

	volume, err := c.srcZoneClient.describeVolume(
		ctx,
		link.LeaderDiskID,
		true, // exactDiskIDMatch
	)
	if err != nil {
		return err
	}

	mediaKind := volume.GetStorageMediaKind()
	if isLocalDiskMediaKind(mediaKind) {
		return errors.NewNonRetriableErrorf(
			"transferring local volumes via a link is not supported",
		)
	}

	directMirrorGroup := core_protos.
		EStorageMediaKind_STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP
	if mediaKind == directMirrorGroup {
		return errors.NewNonRetriableErrorf(
			"direct-mirror group transfers require a destination storage pool",
		)
	}

	encryptionDesc, err := getEncryptionDesc(volume.GetEncryptionDesc())
	if err != nil {
		return err
	}

	encryptionSpec, err := getEncryptionSpec(encryptionDesc)
	if err != nil {
		return err
	}

	opts := makeCreateVolumeOpts(volume, encryptionSpec)
	opts.TagsStr = tagsStr

	// TODO: Preserve cross-cell overlays once DM can select an equivalent
	// base checkpoint in the target cell. For now they are copied in full.
	if volume.GetBaseDiskId() != "" && link.LeaderCellID == link.FollowerCellID {
		opts.BaseDiskId = volume.GetBaseDiskId()
		opts.BaseDiskCheckpointId = volume.GetBaseDiskCheckpointId()
	}

	// Confirm the task generation after reading the source volume.
	if err := saveState(); err != nil {
		return err
	}

	return c.dstZoneClient.createVolume(
		ctx,
		link.FollowerDiskID,
		volume.GetBlocksCount(),
		opts,
	)
}
