package nbs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/golang/protobuf/jsonpb"
	private_protos "github.com/ydb-platform/nbs/cloud/blockstore/private/api/protos"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Temporary follower tags identify the source volume and owning transfer task.
// Used to verify ownership during retries and cleanup, then removed on success.
const (
	volumeLinkSourceDiskIDTag = "source-disk-id"
	volumeLinkTaskIDTag       = "volume-link-task-id"
)

type VolumeLink struct {
	LeaderDiskID   string `json:"LeaderDiskId"`
	LeaderCellID   string `json:"LeaderCellId"`
	FollowerDiskID string `json:"FollowerDiskId"`
	FollowerCellID string `json:"FollowerCellId"`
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

func volumeLinkSourceID(link VolumeLink) string {
	if link.LeaderCellID == link.FollowerCellID {
		return link.LeaderDiskID
	}

	return link.LeaderCellID + "/" + link.LeaderDiskID
}

////////////////////////////////////////////////////////////////////////////////

// The transfer task uses task error types to choose retry, cleanup or recovery.
// wrapError leaves some permanent SDK errors unclassified, which would bypass
// that failure handling. Mark them as non-retriable before returning the error.
// Context cancellation and timeouts are retriable so a later execution can
// resume the transfer.
func NormalizeVolumeLinkError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, errors.NewEmptyRetriableError()) ||
		errors.Is(err, errors.NewEmptyNonRetriableError()) ||
		errors.Is(err, errors.NewEmptyNonCancellableError()) {

		return err
	}

	var clientError *nbs_client.ClientError
	if errors.As(err, &clientError) {
		wrapped := wrapError(err)
		if errors.Is(wrapped, errors.NewEmptyRetriableError()) ||
			errors.Is(wrapped, errors.NewEmptyNonRetriableError()) {

			return wrapped
		}

		return errors.NewNonRetriableError(wrapped)
	}

	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {

		return errors.NewRetriableError(err)
	}

	return err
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

func (c *client) describeVolumeForLink(
	ctx context.Context,
	diskID string,
) (*protos.TVolume, error) {

	response, err := c.nbs.Impl.DescribeVolume(
		c.withTimeoutHeader(ctx),
		&protos.TDescribeVolumeRequest{
			Headers: &protos.THeaders{ExactDiskIdMatch: true},
			DiskId:  diskID,
		},
	)
	if err != nil {
		return nil, NormalizeVolumeLinkError(err)
	}

	return response.GetVolume(), nil
}

// Keep actions on the physical volumes selected by the transfer task.
func (c *client) executeVolumeLinkAction(
	ctx context.Context,
	action string,
	input []byte,
) ([]byte, error) {

	response, err := c.nbs.Impl.ExecuteAction(
		c.withTimeoutHeader(ctx),
		&protos.TExecuteActionRequest{
			Headers: &protos.THeaders{ExactDiskIdMatch: true},
			Action:  action,
			Input:   input,
		},
	)
	if err != nil {
		return nil, NormalizeVolumeLinkError(err)
	}

	if failure := response.GetError(); failure != nil {
		clientError := &nbs_client.ClientError{
			Code:    failure.Code,
			Message: failure.Message,
		}

		if clientError.Failed() {
			return nil, NormalizeVolumeLinkError(clientError)
		}
	}

	return response.GetOutput(), nil
}

func (c *client) finalizeVolumeLinkTarget(
	ctx context.Context,
	link VolumeLink,
	taskID string,
) error {

	for attempt := 0; ; attempt++ {
		volume, err := c.describeVolumeForLink(ctx, link.FollowerDiskID)
		if err != nil {
			return err
		}

		ownerTaskID := volume.GetTags()[volumeLinkTaskIDTag]
		sourceDiskID := volume.GetTags()[volumeLinkSourceDiskIDTag]
		if ownerTaskID == "" && sourceDiskID == "" {
			return nil
		}

		if ownerTaskID != taskID ||
			(sourceDiskID != "" && sourceDiskID != volumeLinkSourceID(link)) {

			return errors.NewNonRetriableErrorf(
				"target volume ownership changed before finalization",
			)
		}

		request := &private_protos.TModifyTagsRequest{
			DiskId:        link.FollowerDiskID,
			ConfigVersion: volume.ConfigVersion,
			TagsToRemove: []string{
				volumeLinkSourceDiskIDTag + "=" + volumeLinkSourceID(link),
				volumeLinkTaskIDTag + "=" + taskID,
			},
		}

		input, err := new(jsonpb.Marshaler).MarshalToString(request)
		if err != nil {
			return errors.NewNonRetriableError(err)
		}

		output, err := c.executeVolumeLinkAction(
			ctx,
			"ModifyTags",
			[]byte(input),
		)
		if err != nil {
			if isAbortedError(err) && attempt < maxConsecutiveRetries {
				continue
			}

			return err
		}

		err = jsonpb.Unmarshal(
			bytes.NewReader(output),
			&private_protos.TModifyTagsResponse{},
		)
		if err != nil {
			return errors.NewNonRetriableError(err)
		}

		return nil
	}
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

	return NormalizeVolumeLinkError(c.nbs.CreateVolumeLink(
		c.withTimeoutHeader(ctx),
		link.LeaderDiskID,
		link.FollowerDiskID,
		link.FollowerCellID,
	))
}

////////////////////////////////////////////////////////////////////////////////

func parseVolumeLinkStatus(output []byte) (VolumeLinkStatus, error) {
	var result struct {
		Error        *core_protos.TError `json:"error"`
		Status       VolumeLinkState     `json:"status"`
		LinkUUID     string              `json:"linkUUID"`
		ErrorMessage string              `json:"errorMessage"`
	}

	if err := json.Unmarshal(output, &result); err != nil {
		return VolumeLinkStatus{}, errors.NewNonRetriableErrorf(
			"failed to parse getlinkstatus response: %v",
			err,
		)
	}

	if result.Error != nil {
		err := &nbs_client.ClientError{
			Code:    result.Error.Code,
			Message: result.Error.Message,
		}

		if !err.Succeeded() {
			return VolumeLinkStatus{}, NormalizeVolumeLinkError(err)
		}
	}

	switch result.Status {
	case VolumeLinkStateNone,
		VolumeLinkStateNotFound,
		VolumeLinkStatePreparing,
		VolumeLinkStateLeadershipTransferring,
		VolumeLinkStateLeadershipTransferred,
		VolumeLinkStateCompleted,
		VolumeLinkStateError:

		return VolumeLinkStatus{
			State:        result.Status,
			LinkUUID:     result.LinkUUID,
			ErrorMessage: result.ErrorMessage,
		}, nil
	default:
		return VolumeLinkStatus{}, errors.NewNonRetriableErrorf(
			"unknown volume link status %q",
			result.Status,
		)
	}
}

func (c *client) GetVolumeLinkStatus(
	ctx context.Context,
	link VolumeLink,
) (status VolumeLinkStatus, err error) {

	defer c.metrics.StatRequest("GetVolumeLinkStatus")(&err)
	if err := c.validateVolumeLink(link); err != nil {
		return VolumeLinkStatus{}, err
	}

	// The NBS action expects the field names from VolumeLink's JSON tags.
	input, err := json.Marshal(link)
	if err != nil {
		return VolumeLinkStatus{}, errors.NewNonRetriableError(err)
	}

	output, err := c.executeVolumeLinkAction(ctx, "getlinkstatus", input)
	if err != nil {
		return VolumeLinkStatus{}, err
	}

	return parseVolumeLinkStatus(output)
}

////////////////////////////////////////////////////////////////////////////////

// Resolve the logical disk ID to the physical name used by transfer requests.
func (c *client) ResolveVolumeLinkSource(
	ctx context.Context,
	logicalDiskID string,
) (string, error) {

	volume, err := c.describeVolume(ctx, logicalDiskID)
	if err != nil {
		return "", NormalizeVolumeLinkError(err)
	}

	physicalDiskID := volume.GetDiskId()
	if physicalDiskID == logicalDiskID {
		return physicalDiskID, nil
	}

	// NBS tries the alternate name only when the logical ID has no suffix.
	if !strings.HasSuffix(logicalDiskID, "-copy") &&
		physicalDiskID == logicalDiskID+"-copy" {

		return physicalDiskID, nil
	}

	return "", errors.NewNonRetriableErrorf(
		"logical disk %q resolved to unrelated volume %q",
		logicalDiskID,
		physicalDiskID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func validateVolumeLinkTarget(
	target *protos.TVolume,
	source *protos.TVolume,
	link VolumeLink,
	taskID string,
) error {

	if target.GetTags()[volumeLinkTaskIDTag] != taskID ||
		target.GetTags()[volumeLinkSourceDiskIDTag] != volumeLinkSourceID(link) {

		return errors.NewNonRetriableErrorf(
			"target volume %s/%s does not belong to transfer task %q",
			link.FollowerCellID,
			link.FollowerDiskID,
			taskID,
		)
	}

	if target.GetBlockSize() != source.GetBlockSize() ||
		target.GetBlocksCount() != source.GetBlocksCount() {

		return errors.NewNonRetriableErrorf(
			"volume link target geometry differs from the source",
		)
	}

	return nil
}

// Create a physical follower for the existing logical disk in DM.
func (f *factory) CreateVolumeLinkTarget(
	ctx context.Context,
	saveState func() error,
	link VolumeLink,
	taskID string,
) error {

	if err := link.Validate(); err != nil {
		return err
	}

	if taskID == "" {
		return errors.NewNonRetriableErrorf(
			"volume link task ID must be specified",
		)
	}

	if saveState == nil {
		return errors.NewNonRetriableErrorf(
			"volume link state saver must be specified",
		)
	}

	source, err := f.getClient(ctx, link.LeaderCellID)
	if err != nil {
		return err
	}

	target, err := f.getClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	volume, err := source.describeVolumeForLink(ctx, link.LeaderDiskID)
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

	existing, err := target.describeVolumeForLink(ctx, link.FollowerDiskID)
	if err == nil {
		return validateVolumeLinkTarget(existing, volume, link, taskID)
	}

	if !IsNotFoundError(err) {
		return err
	}

	encryptionDesc, err := getEncryptionDesc(volume.GetEncryptionDesc())
	if err != nil {
		return err
	}

	encryptionSpec, err := getEncryptionSpec(encryptionDesc)
	if err != nil {
		return err
	}

	// Confirm that the task still owns this execution after the reads above.
	if err := saveState(); err != nil {
		return err
	}

	// TODO: Support transfers that keep the target as an overlay volume.
	err = target.createVolume(
		ctx,
		link.FollowerDiskID,
		volume.GetBlocksCount(),
		&nbs_client.CreateVolumeOpts{
			BlockSize:        volume.GetBlockSize(),
			StorageMediaKind: mediaKind,
			CloudId:          volume.GetCloudId(),
			FolderId:         volume.GetFolderId(),
			TabletVersion:    volume.GetTabletVersion(),
			PartitionsCount:  volume.GetPartitionsCount(),
			IsSystem:         volume.GetIsSystem(),
			ProjectId:        volume.GetProjectId(),
			ChannelsCount:    volume.GetChannelsCount(),
			EncryptionSpec:   encryptionSpec,
			TagsStr: fmt.Sprintf(
				"%s=%s,%s=%s",
				volumeLinkSourceDiskIDTag,
				volumeLinkSourceID(link),
				volumeLinkTaskIDTag,
				taskID,
			),
		},
	)
	if err != nil {
		return NormalizeVolumeLinkError(err)
	}

	// Recheck ownership in case another task created the same volume first.
	existing, err = target.describeVolumeForLink(ctx, link.FollowerDiskID)
	if err != nil {
		return err
	}

	return validateVolumeLinkTarget(existing, volume, link, taskID)
}

////////////////////////////////////////////////////////////////////////////////

// Delete a follower owned by this task before it starts creating the link.
func (f *factory) DeleteVolumeLinkTarget(
	ctx context.Context,
	link VolumeLink,
	taskID string,
) error {

	if err := link.Validate(); err != nil {
		return err
	}

	target, err := f.getClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	volume, err := target.describeVolumeForLink(ctx, link.FollowerDiskID)
	if IsNotFoundError(err) {
		return nil
	}

	if err != nil {
		return err
	}

	if taskID == "" ||
		volume.GetTags()[volumeLinkTaskIDTag] != taskID ||
		volume.GetTags()[volumeLinkSourceDiskIDTag] != volumeLinkSourceID(link) {

		return nil
	}

	_, err = target.nbs.Impl.DestroyVolume(
		target.withTimeoutHeader(ctx),
		&protos.TDestroyVolumeRequest{
			Headers: &protos.THeaders{ExactDiskIdMatch: true},
			DiskId:  link.FollowerDiskID,
			Sync:    true,
		},
	)
	if IsNotFoundError(err) {
		return nil
	}

	return NormalizeVolumeLinkError(err)
}

// Remove the follower's temporary tags after the task saves COMPLETED.
func (f *factory) FinalizeVolumeLinkTarget(
	ctx context.Context,
	link VolumeLink,
	taskID string,
) error {

	if err := link.Validate(); err != nil {
		return err
	}

	if taskID == "" {
		return errors.NewNonRetriableErrorf(
			"volume link task ID must be specified",
		)
	}

	target, err := f.getClient(ctx, link.FollowerCellID)
	if err != nil {
		return err
	}

	return target.finalizeVolumeLinkTarget(ctx, link, taskID)
}
