package nbs

import (
	"context"

	storage_protos "github.com/ydb-platform/nbs/cloud/blockstore/libs/storage/protos"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type VolumeLink struct {
	LeaderDiskID   string
	LeaderCellID   string
	FollowerDiskID string
	FollowerCellID string
}

type VolumeLinkState string

const (
	VolumeLinkStateNone                   VolumeLinkState = "LINK_STATUS_NONE"
	VolumeLinkStateNotFound               VolumeLinkState = "LINK_STATUS_NOT_FOUND"
	VolumeLinkStatePreparing              VolumeLinkState = "LINK_STATUS_PREPARING"
	VolumeLinkStateLeadershipTransferring VolumeLinkState = "LINK_STATUS_LEADERSHIP_TRANSFERRING"
	VolumeLinkStateLeadershipTransferred  VolumeLinkState = "LINK_STATUS_LEADERSHIP_TRANSFERRED"
	VolumeLinkStateCompleted              VolumeLinkState = "LINK_STATUS_COMPLETED"
	VolumeLinkStateError                  VolumeLinkState = "LINK_STATUS_ERROR"
)

type VolumeLinkStatus struct {
	State        VolumeLinkState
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

	return wrapError(c.nbs.CreateVolumeLink(
		c.withTimeoutHeader(ctx),
		link.LeaderDiskID,
		link.FollowerDiskID,
		link.FollowerCellID,
	))
}

////////////////////////////////////////////////////////////////////////////////

func (c *client) GetVolumeLinkStatus(
	ctx context.Context,
	link VolumeLink,
) (status VolumeLinkStatus, err error) {

	defer c.metrics.StatRequest("GetVolumeLinkStatus")(&err)
	if err := c.validateVolumeLink(link); err != nil {
		return VolumeLinkStatus{}, err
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
		return VolumeLinkStatus{}, err
	}

	return VolumeLinkStatus{
		State:        VolumeLinkState(response.GetStatus().String()),
		LinkUUID:     response.GetLinkUUID(),
		ErrorMessage: response.GetErrorMessage(),
	}, nil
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

	// Confirm the task generation after reading the source volume.
	if err := saveState(); err != nil {
		return err
	}

	// TODO: Support transfers that keep the target as an overlay volume.
	return c.dstZoneClient.createVolume(
		ctx,
		link.FollowerDiskID,
		volume.GetBlocksCount(),
		opts,
	)
}
