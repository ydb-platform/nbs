package filesystem

import (
	"context"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type createFilesystemTask struct {
	storage      resources.Storage
	factory      nfs.Factory
	scheduler    tasks.Scheduler
	cellSelector cells.CellSelector
	request      *protos.CreateFilesystemRequest
	state        *protos.CreateFilesystemTaskState
}

func (t *createFilesystemTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *createFilesystemTask) Load(request, state []byte) error {
	t.request = &protos.CreateFilesystemRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.CreateFilesystemTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *createFilesystemTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	client, err := SelectCellForFilesystem(
		ctx,
		execCtx,
		t.state,
		t.request,
		t.cellSelector,
		t.factory,
	)
	if err != nil {
		return err
	}
	defer client.Close()

	selfTaskID := execCtx.GetTaskID()

	filesystemMeta, err := t.storage.CreateFilesystem(ctx, resources.FilesystemMeta{
		ID:          t.request.Filesystem.FilesystemId,
		ZoneID:      client.ZoneID(),
		BlocksCount: t.request.BlocksCount,
		BlockSize:   t.request.BlockSize,
		Kind:        fsKindToString(t.request.Kind),
		CloudID:     t.request.CloudId,
		FolderID:    t.request.FolderId,

		CreateRequest: t.request,
		CreateTaskID:  selfTaskID,
		CreatingAt:    time.Now(),
		CreatedBy:     "", // TODO: Extract CreatedBy from execCtx
		IsExternal:    t.request.IsExternal,
	})
	if err != nil {
		return err
	}

	if filesystemMeta == nil {
		return errors.NewNonCancellableErrorf(
			"id %v is not accepted",
			t.request.Filesystem.FilesystemId,
		)
	}

	if filesystemMeta.IsExternal {
		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, selfTaskID+"_create_external"),
			"filesystem.CreateExternalFilesystem",
			"",
			t.request,
		)
		if err != nil {
			return err
		}

		t.state.CreateExternalFilesystemTaskID = taskID

		err = execCtx.SaveState(ctx)
		if err != nil {
			return err
		}

		_, err = t.scheduler.WaitTask(ctx, execCtx, taskID)
		if err != nil {
			return err
		}

		filesystemMeta, err = t.storage.GetFilesystemMeta(
			ctx,
			t.request.Filesystem.FilesystemId,
		)
		if err != nil {
			return err
		}

		// Expect that filesystemMeta contains actual external storage cluster
		// name at the time of filesystem.CreateExternalFilesystem finishes
		t.state.ExternalStorageClusterName = filesystemMeta.ExternalStorageClusterName
	} else {
		err = client.Create(
			ctx,
			t.request.Filesystem.FilesystemId,
			nfs.CreateFilesystemParams{
				CloudID:     t.request.CloudId,
				FolderID:    t.request.FolderId,
				BlocksCount: t.request.BlocksCount,
				BlockSize:   t.request.BlockSize,
				Kind:        t.request.Kind,
			},
		)
		if err != nil {
			return err
		}
	}

	filesystemMeta.CreatedAt = time.Now()
	return t.storage.FilesystemCreated(ctx, *filesystemMeta)
}

func (t *createFilesystemTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	selfTaskID := execCtx.GetTaskID()

	fs, err := t.storage.DeleteFilesystem(
		ctx,
		t.request.Filesystem.FilesystemId,
		selfTaskID,
		time.Now(),
	)
	if err != nil {
		return err
	}

	if fs == nil {
		return errors.NewNonCancellableErrorf(
			"id %v is not accepted",
			t.request.Filesystem.FilesystemId,
		)
	}

	if fs.IsExternal {
		taskID, err := t.scheduler.ScheduleTask(
			headers.SetIncomingIdempotencyKey(ctx, selfTaskID+"_delete_external"),
			"filesystem.DeleteExternalFilesystem",
			"",
			t.request,
		)
		if err != nil {
			return err
		}

		_, err = t.scheduler.WaitTask(ctx, execCtx, taskID)
		if err != nil {
			return err
		}
	} else if len(fs.ZoneID) > 0 {
		// The filesystem is created in the cell that is saved in its
		// metadata. Without the cell nothing is created yet.
		deleter, err := t.factory.NewDeleter(ctx, fs.ZoneID)
		if err != nil {
			return err
		}
		defer deleter.Close()

		err = deleter.Delete(ctx, t.request.Filesystem.FilesystemId, false)
		if err != nil {
			return err
		}
	}

	return t.storage.FilesystemDeleted(
		ctx,
		t.request.Filesystem.FilesystemId,
		time.Now(),
	)
}

func (t *createFilesystemTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *createFilesystemTask) GetResponse() proto.Message {
	return &disk_manager.CreateFilesystemResponse{
		ExternalStorageClusterName: t.state.ExternalStorageClusterName,
	}
}
