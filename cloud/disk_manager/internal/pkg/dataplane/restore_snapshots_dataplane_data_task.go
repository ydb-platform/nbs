package dataplane

import (
	"context"
	"fmt"
	"slices"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
)

////////////////////////////////////////////////////////////////////////////////

type restoreSnapshotsDataplaneDataTask struct {
	backup interface {
		backup.SnapshotLister
		backup.ChunkMetadataReader
	}
	storage       storage.SnapshotsRestoreStorage
	scheduler     tasks.Scheduler
	inflightLimit int
	batchSize     int
	state         *protos.RestoreSnapshotsDataplaneDataTaskState
}

func (t *restoreSnapshotsDataplaneDataTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *restoreSnapshotsDataplaneDataTask) Load(request, state []byte) error {
	if err := proto.Unmarshal(
		request, &protos.RestoreSnapshotsDataplaneDataRequest{},
	); err != nil {
		return err
	}

	t.state = &protos.RestoreSnapshotsDataplaneDataTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *restoreSnapshotsDataplaneDataTask) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *restoreSnapshotsDataplaneDataTask) GetResponse() proto.Message {
	return &empty.Empty{}
}

func (t *restoreSnapshotsDataplaneDataTask) schedule(
	ctx context.Context,
	masterTaskID string,
	snapshot *protos.RestoreSnapshotDataRequest,
) (string, error) {

	key := fmt.Sprintf(
		"%s_restore_snapshot_dataplane_metadata_%s",
		snapshot.SnapshotId,
		masterTaskID,
	)
	return t.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, key),
		"dataplane.RestoreSnapshotDataTask",
		"",
		snapshot,
	)
}

func (t *restoreSnapshotsDataplaneDataTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if t.inflightLimit <= 0 || t.batchSize <= 0 {
		return errors.NewNonRetriableErrorf("restore limits must be positive")
	}

	snapshots, err := t.backup.ListSnapshots(ctx)
	if err != nil {
		return err
	}

	snapshotIDs, err := t.storage.ListSnapshots(ctx)
	if err != nil {
		return err
	}

	existing := snapshotIDs.Ready
	children := make(map[string]*protos.RestoreSnapshotDataRequest)
	for _, snapshot := range t.state.InflightSnapshots {
		// Recover children even if they made their snapshots Ready already.
		taskID, err := t.schedule(ctx, execCtx.GetTaskID(), snapshot)
		if err != nil {
			return err
		}

		children[taskID] = snapshot
		existing.Add(snapshot.SnapshotId)
	}

	var pending []*protos.RestoreSnapshotDataRequest
	for _, snapshot := range snapshots {
		if !existing.Has(snapshot.SnapshotId) {
			pending = append(pending, snapshot)
			existing.Add(snapshot.SnapshotId)
		}
	}

	slices.Reverse(pending)

	for len(pending) != 0 || len(children) != 0 {
		for len(pending) != 0 && len(children) < t.inflightLimit {
			last := len(pending) - 1
			snapshot := pending[last]
			t.state.InflightSnapshots = append(
				t.state.InflightSnapshots, snapshot,
			)
			if err = execCtx.SaveState(ctx); err != nil {
				return err
			}

			taskID, err := t.schedule(ctx, execCtx.GetTaskID(), snapshot)
			if err != nil {
				return err
			}

			children[taskID] = snapshot
			pending[last] = nil
			pending = pending[:last]
		}

		ended, err := t.waitChildren(ctx, children)
		if err != nil {
			return err
		}

		removed := make(map[string]bool)
		for _, taskID := range ended {
			removed[children[taskID].SnapshotId] = true
			delete(children, taskID)
		}

		var inflight []*protos.RestoreSnapshotDataRequest
		for _, snapshot := range t.state.InflightSnapshots {
			if !removed[snapshot.SnapshotId] {
				inflight = append(inflight, snapshot)
			}
		}

		t.state.InflightSnapshots = inflight
		if err = execCtx.SaveState(ctx); err != nil {
			return err
		}
	}

	return t.storage.FinalizeRestoreChunkBlobs(
		ctx, t.batchSize, t.backup.GetChunkMetadata,
	)
}

func (t *restoreSnapshotsDataplaneDataTask) waitChildren(
	ctx context.Context,
	children map[string]*protos.RestoreSnapshotDataRequest,
) ([]string, error) {

	taskIDs := make([]string, 0, len(children))
	for taskID := range children {
		taskIDs = append(taskIDs, taskID)
	}

	ended, err := t.scheduler.WaitAnyTasksEnded(ctx, taskIDs)
	if err != nil {
		return nil, err
	}

	for _, taskID := range ended {
		op, err := t.scheduler.GetOperation(ctx, taskID)
		if err != nil {
			return nil, err
		}

		if op.GetError() != nil {
			logging.Warn(
				ctx,
				"restore snapshot %s child %s failed: %s",
				children[taskID].SnapshotId,
				taskID,
				op.GetError().Message,
			)
		}
	}

	return ended, nil
}

func (t *restoreSnapshotsDataplaneDataTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	var taskIDs []string
	for _, snapshot := range t.state.InflightSnapshots {
		taskID, err := t.schedule(ctx, execCtx.GetTaskID(), snapshot)
		if err != nil {
			return err
		}

		if _, err = t.scheduler.CancelTask(ctx, taskID); err != nil {
			return err
		}

		taskIDs = append(taskIDs, taskID)
	}

	for _, taskID := range taskIDs {
		if err := t.scheduler.WaitTaskEnded(ctx, taskID); err != nil {
			return err
		}
	}

	return nil
}
