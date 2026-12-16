package nbs

import (
	"context"

	storage_protos "github.com/ydb-platform/nbs/cloud/blockstore/libs/storage/protos"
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

// The caller obtains the destination checkpoint from the image pool.
type VolumeLinkTargetParams struct {
	Tags                 string
	BaseDiskID           string
	BaseDiskCheckpointID string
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

// A local cell may have a different name in DM and NBS. Let the server
// resolve both endpoints locally, keeping the DM IDs for client selection.
func (l VolumeLink) requestCellIDs() (string, string) {
	if l.LeaderCellID == l.FollowerCellID {
		return "", ""
	}

	return l.LeaderCellID, l.FollowerCellID
}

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

	_, followerCellID := link.requestCellIDs()
	return wrapError(c.nbs.CreateVolumeLink(
		c.withTimeoutHeader(ctx),
		link.LeaderDiskID,
		link.FollowerDiskID,
		followerCellID,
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

	leaderCellID, followerCellID := link.requestCellIDs()
	response := &storage_protos.TGetLinkStatusResponse{}
	err = c.executeAction(
		ctx,
		"getlinkstatus",
		&storage_protos.TGetLinkStatusRequest{
			LeaderDiskId:   link.LeaderDiskID,
			LeaderCellId:   leaderCellID,
			FollowerDiskId: link.FollowerDiskID,
			FollowerCellId: followerCellID,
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

// Create a physical follower for the existing logical disk in DM.
func (c *multiZoneClient) CreateVolumeLinkTarget(
	ctx context.Context,
	saveState func() error,
	link VolumeLink,
	params VolumeLinkTargetParams,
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
	opts.TagsStr = params.Tags

	// An overlay must never silently become a full copy. The pool verifies
	// that the destination base belongs to the same image as the source.
	if (volume.GetBaseDiskId() != "") != (params.BaseDiskID != "") ||
		volume.GetBaseDiskCheckpointId() != params.BaseDiskCheckpointID ||
		(params.BaseDiskID != "" && params.BaseDiskCheckpointID == "") ||
		(link.LeaderCellID == link.FollowerCellID &&
			volume.GetBaseDiskId() != params.BaseDiskID) {

		return errors.NewNonRetriableErrorf(
			"incompatible overlay bases for %q and %q",
			link.LeaderDiskID,
			link.FollowerDiskID,
		)
	}

	opts.BaseDiskId = params.BaseDiskID
	opts.BaseDiskCheckpointId = params.BaseDiskCheckpointID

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
