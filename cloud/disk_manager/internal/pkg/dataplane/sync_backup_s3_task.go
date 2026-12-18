package dataplane

import (
	"context"
	"fmt"
	"slices"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
)

// The database owns phase and copy-batch progress. Import rows commit
// independently of task state. Task state retains import cursors and failures.
type syncBackupS3Task struct {
	recoveryID    string
	store         *storage.BackupSyncStorage
	backupFactory recoveryBackupFactory
	request       *protos.SyncBackupS3Request
	state         *protos.SyncBackupS3TaskState
	scheduler     tasks.Scheduler
	batchSize     int
}

func (t *syncBackupS3Task) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *syncBackupS3Task) Load(request, state []byte) error {
	t.request = &protos.SyncBackupS3Request{}
	t.state = &protos.SyncBackupS3TaskState{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	return proto.Unmarshal(state, t.state)
}

func (t *syncBackupS3Task) GetMetadata(context.Context) (proto.Message, error) {
	return &empty.Empty{}, nil
}

func (t *syncBackupS3Task) GetResponse() proto.Message {
	return &empty.Empty{}
}

func (t *syncBackupS3Task) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	// Retain the recovery ID, phase and temporary tables. Continuing recovery
	// requires an explicit request after inspecting the previous execution.
	return nil
}

func (t *syncBackupS3Task) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if len(t.request.BackupSources) == 0 {
		return errors.NewNonRetriableErrorf(
			"at least one backup source is required",
		)
	}

	for _, source := range t.request.BackupSources {
		if err := validateRecoveryBackup(source); err != nil {
			return err
		}
	}

	if t.batchSize <= 0 {
		return errors.NewNonRetriableErrorf("recovery limits must be positive")
	}

	t.store = t.store.WithOwnerTaskID(execCtx.GetTaskID())
	for {
		recoveryID, phase, err := t.store.AcquireRecovery(
			ctx,
			execCtx.GetTaskID(),
			t.request.GetContinueRecovery(),
		)
		if err != nil {
			return err
		}

		t.recoveryID = recoveryID
		switch phase {
		case storage.SyncCreateTables:
			err = t.store.CreateTemporaryTables(ctx, recoveryID)
		case storage.SyncCopyChunks:
			if !t.request.GetSkipChunkCopy() {
				err = t.runBackupRestorationTasks(ctx, execCtx, false)
			}

		case storage.SyncRestoreMetadata:
			err = t.runBackupRestorationTasks(ctx, execCtx, true)

		case storage.SyncFinalizeReferences:
			err = t.finalizeReferences(ctx, recoveryID)
		// Publish snapshots only after chunk_blobs and chunk_map are fully
		// imported. Until then restored snapshots cannot be deleted, and new
		// snapshots cannot reference restored chunks. Replaying an import batch
		// after a failed task-state save is therefore safe. Durable phases fence
		// chunk and map imports before snapshot publication begins.
		case storage.SyncImportChunks,
			storage.SyncImportMaps,
			storage.SyncImportSnapshots:
			var done bool
			for !done && err == nil {
				done, err = t.importBatch(ctx, execCtx, phase)
			}

		case storage.SyncDisableFallback:
			// DisableFallback commits before CompleteRecoveryPhase below.
			// If the worker stops between these commits, it repeats the
			// assignment to false, then advances the phase. It never enables
			// fallback again or releases deletions before disabling it.
			err = t.store.DisableFallback(ctx, recoveryID)
		case storage.SyncReleaseDeletions:
			var done bool
			for !done && err == nil {
				done, err = t.store.ReleaseDeletionBatch(ctx, recoveryID, t.batchSize)
			}

		case storage.SyncDropTables:
			err = t.store.DropTemporaryTables(ctx, recoveryID)
		case storage.SyncDone:
			return nil
		default:
			return errors.NewNonRetriableErrorf(
				"unknown recovery phase %d",
				phase,
			)
		}

		if err != nil {
			return err
		}

		if err = t.store.CompleteRecoveryPhase(ctx, recoveryID, phase); err != nil {
			return err
		}
	}
}

// Tasks that copy chunks or restore metadata run one at a time. Metadata
// restoration skips Ready snapshots already restored from an earlier source.
func (t *syncBackupS3Task) runBackupRestorationTasks(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	metadata bool,
) error {

	for index := range t.request.BackupSources {
		if !metadata && slices.Contains(
			t.state.CompletedChunkCopySourceIndices, uint32(index),
		) {
			continue
		}

		source := t.request.BackupSources[index]
		var taskType string
		var request proto.Message
		if metadata {
			taskType = "dataplane.RestoreSnapshotsDataplaneData"
			request = &protos.RestoreSnapshotsDataplaneDataRequest{
				RecoveryId:   t.recoveryID,
				BackupSource: source,
			}
		} else {
			taskType = "dataplane.RestoreBackupChunksToNormalS3"
			request = &protos.RestoreBackupChunksToNormalS3Request{
				BackupSource: source,
			}
		}

		idempotencyKey := fmt.Sprintf(
			"%s/source/%d/%s",
			execCtx.GetTaskID(), index, taskType,
		)
		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, idempotencyKey),
			taskType, "", request,
		)
		if err != nil {
			return err
		}

		if err := t.scheduler.WaitTaskEnded(ctx, taskID); err != nil {
			return err
		}

		operation, err := t.scheduler.GetOperation(ctx, taskID)
		if err != nil {
			return err
		}

		if !metadata && operation.GetError() == nil {
			t.state.CompletedChunkCopySourceIndices = append(
				t.state.CompletedChunkCopySourceIndices, uint32(index),
			)
			if err := execCtx.SaveState(ctx); err != nil {
				return err
			}
		}

		if operation.GetError() != nil &&
			!slices.Contains(t.state.FailedSourceTaskIds, taskID) {

			t.state.FailedSourceTaskIds = append(
				t.state.FailedSourceTaskIds,
				taskID,
			)
			if err := execCtx.SaveState(ctx); err != nil {
				return err
			}
		}
	}

	// Finish all sources, but keep the current phase if any child failed.
	// Continuation must retry chunk copying before metadata can be published.
	if len(t.state.FailedSourceTaskIds) != 0 {
		return errors.NewNonRetriableErrorf(
			"backup restoration tasks failed: %v",
			t.state.FailedSourceTaskIds,
		)
	}

	return nil
}

func (t *syncBackupS3Task) finalizeReferences(
	ctx context.Context,
	recoveryID string,
) error {

	var sources []recoveryBackup
	for _, config := range t.request.BackupSources {
		source, err := t.backupFactory(config)
		if err != nil {
			return err
		}

		sources = append(sources, source)
	}

	temporary, err := t.store.TemporaryStorage(recoveryID)
	if err != nil {
		return err
	}

	return temporary.(storage.SnapshotsRestoreStorage).
		FinalizeRestoreChunkBlobs(
			ctx,
			t.batchSize,
			func(ctx context.Context, chunkID string) (
				chunks.ChunkBlob, error,
			) {

				return readRecoveryChunkMetadata(ctx, sources, chunkID)
			},
		)
}

func (t *syncBackupS3Task) importBatch(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	phase uint32,
) (bool, error) {

	cursor, done, err := t.store.ImportBatch(
		ctx,
		t.recoveryID,
		phase,
		t.batchSize,
		t.state.ImportCursors[phase],
	)
	if err != nil {
		return false, err
	}

	if t.state.ImportCursors == nil {
		t.state.ImportCursors = make(map[uint32]*protos.BackupSyncImportCursor)
	}

	t.state.ImportCursors[phase] = cursor
	return done, execCtx.SaveState(ctx)
}
