package dataplane

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/exporter"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestExportHoldsPrimarySnapshot(t *testing.T) {
	ctx := newContext()
	storageMock := storage_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	// The mocks fail the test on a call without an expectation, such as
	// LockSnapshot.
	execCtx.On("GetTaskID").Return("task")
	storageMock.On("HoldSnapshotForExport", ctx, "snapshot", "task").
		Return(nil).Once()
	storageMock.On("CheckSnapshotReady", ctx, "snapshot").Return(
		storage.SnapshotMeta{ID: "snapshot", Ready: true},
		nil,
	).Once()
	execCtx.On("SaveState", ctx).Return(nil).Once()

	task := &exportSnapshotTask{
		config: &server_config.ExportConfig{
			SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
		},
		storage: storageMock,
		request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
		state:   &protos.ExportSnapshotTaskState{},
	}

	_, meta, err := task.selectSource(
		ctx,
		execCtx,
		newSnapshotExportSourceRetries(task.state, 30*time.Minute),
	)
	require.NoError(t, err)
	require.Equal(t, "snapshot", meta.ID)
	require.Equal(t, "primary", task.state.Source)
	mock.AssertExpectationsForObjects(t, storageMock, execCtx)
}

// The snapshot is not read when the hold is refused: another export holds it,
// or it is being deleted.
func TestExportDoesNotReadSnapshotWithoutHold(t *testing.T) {
	for _, holdErr := range []error{
		errors.NewSilentNonRetriableError(
			&storage.SnapshotExportInProgressError{
				SnapshotID: "snapshot",
				TaskID:     "other",
			},
		),
		errors.NewSilentNonRetriableError(&storage.SnapshotNotReadyError{
			SnapshotID: "snapshot",
			Reason:     "not ready",
		}),
	} {
		t.Run(holdErr.Error(), func(t *testing.T) {
			ctx := newContext()
			storageMock := storage_mocks.NewStorageMock()
			execCtx := tasks_mocks.NewExecutionContextMock()

			execCtx.On("GetTaskID").Return("task")
			storageMock.On("HoldSnapshotForExport", ctx, "snapshot", "task").
				Return(holdErr).Once()

			task := &exportSnapshotTask{
				config: &server_config.ExportConfig{
					SourceStorage: server_config.ExportConfig_PRIMARY.Enum(),
				},
				storage: storageMock,
				request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
				state:   &protos.ExportSnapshotTaskState{},
			}

			_, _, err := task.selectSource(
				ctx,
				execCtx,
				newSnapshotExportSourceRetries(task.state, 30*time.Minute),
			)
			require.Equal(t, holdErr, err)
			mock.AssertExpectationsForObjects(t, storageMock, execCtx)
		})
	}
}

func TestExportReleasesSnapshot(t *testing.T) {
	ctx := newContext()
	storageMock := storage_mocks.NewStorageMock()
	execCtx := tasks_mocks.NewExecutionContextMock()

	execCtx.On("GetTaskID").Return("task")
	storageMock.On("ReleaseSnapshotForExport", ctx, "snapshot", "task").
		Return(nil).Once()
	storageMock.On("UnlockSnapshot", ctx, "snapshot", "task").Return(nil).Once()

	task := &exportSnapshotTask{
		storage: storageMock,
		request: &protos.ExportSnapshotRequest{SnapshotId: "snapshot"},
		state:   &protos.ExportSnapshotTaskState{},
	}

	require.NoError(t, task.release(ctx, execCtx))
	mock.AssertExpectationsForObjects(t, storageMock, execCtx)
}

// Holds the objects of the destination bucket. Calls that change the bucket
// panic.
type publishedExportDestination struct {
	exporter.S3Destination
	objects map[string][]byte
}

func (d *publishedExportDestination) ObjectExists(
	ctx context.Context,
	bucket string,
	key string,
) (bool, error) {

	_, exists := d.objects[key]
	return exists, nil
}

func (d *publishedExportDestination) GetObjectWithLimit(
	ctx context.Context,
	bucket string,
	key string,
	limit int64,
) ([]byte, error) {

	return d.objects[key], nil
}

func TestExportFinishesPublishedExport(t *testing.T) {
	for _, published := range []bool{true, false} {
		t.Run(fmt.Sprint(published), func(t *testing.T) {
			ctx := newContext()

			// Every part is confirmed. No source is attached to the task.
			task := exportCheckpointTaskForTest()
			execCtx := &exportCheckpointExecutionContext{task: task, id: "task"}
			parts := task.resume.Manifest.Parts
			require.NoError(t, task.parts.UpsertParts(ctx, "task", parts))
			task.resume.Manifest.Parts = nil
			task.resume.Manifest.BackupUUID = "backup"
			task.resume.Manifest.PartCount = uint32(len(parts))
			task.resume.Initialized = true
			task.resume.Bucket = "bucket"
			task.resume.Prefix = "prefix/"
			task.resume.UploadedPartCount = uint32(len(parts))

			destination := &publishedExportDestination{
				objects: make(map[string][]byte),
			}
			if published {
				manifest, err := json.Marshal(
					exporter.S3Manifest{BackupUUID: "backup"},
				)
				require.NoError(t, err)
				destination.objects["prefix/manifest.json"] = manifest
			}

			finished, err := task.finishPublishedExport(
				ctx,
				execCtx,
				destination,
			)
			require.NoError(t, err)
			require.Equal(t, published, finished)
			require.Equal(t, published, task.resume.Completed)

			stored, err := task.parts.ReadParts(ctx, "task", 0, 2000)
			require.NoError(t, err)
			if published {
				require.Empty(t, stored)
			} else {
				require.Len(t, stored, len(parts))
			}
		})
	}
}
