package common

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

func scheduleCreateDRBasedDiskCheckpointTask(
	ctx context.Context,
	scheduler tasks.Scheduler,
	disk *types.Disk,
	snapshotID string,
	selfTaskID string,
) (string, error) {

	return scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, selfTaskID+"_create_checkpoint"),
		"dataplane.CreateDRBasedDiskCheckpoint",
		"Create checkpoint for snapshot/image "+snapshotID,
		&dataplane_protos.CreateDRBasedDiskCheckpointRequest{
			Disk:               disk,
			CheckpointIdPrefix: snapshotID,
		},
	)
}

func CreateCheckpoint(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	scheduler tasks.Scheduler,
	nbsClient nbs.Client,
	disk *types.Disk,
	snapshotID string,
	selfTaskID string,
	isDiskRegistryBasedDisk bool,
	retryBrokenDRBasedDiskCheckpoint bool,
) (string, error) {

	if !isDiskRegistryBasedDisk {
		checkpointID := snapshotID

		err := nbsClient.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       disk.DiskId,
				CheckpointID: checkpointID,
			},
		)
		if err != nil {
			return "", err
		}

		return checkpointID, nil
	}

	if !retryBrokenDRBasedDiskCheckpoint {
		checkpointID := snapshotID

		err := nbsClient.CreateCheckpoint(
			ctx,
			nbs.CheckpointParams{
				DiskID:       disk.DiskId,
				CheckpointID: checkpointID,
			},
		)
		if err != nil {
			return "", err
		}

		err = nbsClient.EnsureCheckpointReady(ctx, disk.DiskId, checkpointID)
		if err != nil {
			return "", err
		}

		return checkpointID, nil
	}

	taskID, err := scheduleCreateDRBasedDiskCheckpointTask(
		ctx,
		scheduler,
		disk,
		snapshotID,
		selfTaskID,
	)
	if err != nil {
		return "", err
	}

	response, err := scheduler.WaitTask(ctx, execCtx, taskID)
	if err != nil {
		return "", err
	}

	typedResponse, ok := response.(*dataplane_protos.CreateDRBasedDiskCheckpointResponse)
	if !ok {
		return "", errors.NewNonRetriableErrorf(
			"invalid dataplane.CreateDRBasedDiskCheckpoint response type %T",
			response,
		)
	}

	return typedResponse.CheckpointId, nil
}

// Cancels creation of a checkpoint and returns the checkpoints that should be
// deleted from the disk.
func CancelCheckpointCreation(
	ctx context.Context,
	scheduler tasks.Scheduler,
	nbsFactory nbs.Factory,
	disk *types.Disk,
	snapshotID string,
	selfTaskID string,
	retryBrokenDRBasedDiskCheckpoint bool,
) ([]string, error) {

	// The checkpoint of a disk registry based disk is made by a separate
	// task, when broken checkpoints are retried. Otherwise the checkpoint is
	// named after the snapshot.
	madeByTask := false
	namedAfterSnapshot := true

	diskParams, err := describeDisk(ctx, nbsFactory, disk)
	switch {
	case err == nil:
		madeByTask = diskParams.IsDiskRegistryBasedDisk &&
			retryBrokenDRBasedDiskCheckpoint
		namedAfterSnapshot = !madeByTask
	case nbs.IsNotFoundError(err):
		// Nothing to do.
		return nil, nil
	case zones.IsDisabledError(err):
		// Checkpoints are gone together with the zone.
		return nil, nil
	case zones.IsZoneError(err):
		// The disk of a temporarily unavailable zone can't be described, so
		// both checkpoints are returned. Deleting a checkpoint that does not
		// exist is harmless.
		madeByTask = retryBrokenDRBasedDiskCheckpoint
	default:
		return nil, err
	}

	var checkpointIDs []string
	if namedAfterSnapshot {
		checkpointIDs = append(checkpointIDs, snapshotID)
	}

	if madeByTask {
		checkpointID, err := cancelDRBasedDiskCheckpointCreation(
			ctx,
			scheduler,
			disk,
			snapshotID,
			selfTaskID,
		)
		if err != nil {
			return nil, err
		}

		if len(checkpointID) != 0 {
			checkpointIDs = append(checkpointIDs, checkpointID)
		}
	}

	return checkpointIDs, nil
}

////////////////////////////////////////////////////////////////////////////////

func describeDisk(
	ctx context.Context,
	nbsFactory nbs.Factory,
	disk *types.Disk,
) (nbs.DiskParams, error) {

	nbsClient, err := nbsFactory.GetClient(ctx, disk.ZoneId)
	if err != nil {
		return nbs.DiskParams{}, err
	}

	return nbsClient.Describe(ctx, disk.DiskId)
}

// Cancels the checkpoint creation task of a disk registry based disk and
// returns the ID of its last checkpoint.
func cancelDRBasedDiskCheckpointCreation(
	ctx context.Context,
	scheduler tasks.Scheduler,
	disk *types.Disk,
	snapshotID string,
	selfTaskID string,
) (string, error) {

	// Calling 'schedule' just to get ID of the task.
	checkpointTaskID, err := scheduleCreateDRBasedDiskCheckpointTask(
		ctx,
		scheduler,
		disk,
		snapshotID,
		selfTaskID,
	)
	if err != nil {
		return "", err
	}

	_, err = scheduler.CancelTask(ctx, checkpointTaskID)
	if err != nil {
		return "", err
	}

	err = scheduler.WaitTaskEnded(ctx, checkpointTaskID)
	if err != nil {
		return "", err
	}

	metadata, err := scheduler.GetTaskMetadata(ctx, checkpointTaskID)
	if err != nil {
		return "", err
	}

	typedMetadata, ok := metadata.(*dataplane_protos.CreateDRBasedDiskCheckpointMetadata)
	if !ok {
		return "", errors.NewNonRetriableErrorf(
			"invalid dataplane.CreateDRBasedDiskCheckpoint metadata type %T",
			metadata,
		)
	}

	return typedMetadata.CheckpointId, nil
}
