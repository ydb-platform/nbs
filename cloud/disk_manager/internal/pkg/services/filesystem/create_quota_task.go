package filesystem

import (
	"context"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type createQuotaTask struct {
	storage       resources.Storage
	factory       nfs.Factory
	disabledZones *common.DisabledZones
	request       *protos.CreateQuotaRequest
	state         *protos.CreateQuotaTaskState
}

func (t *createQuotaTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *createQuotaTask) Load(request, state []byte) error {
	t.request = &protos.CreateQuotaRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.CreateQuotaTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *createQuotaTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	selfTaskID := execCtx.GetTaskID()

	quotaMeta, err := t.storage.CreateFilesystemQuota(ctx, resources.FilesystemQuotaMeta{
		FilesystemID: t.request.Filesystem.FilesystemId,
		QuotaID:      t.request.QuotaId,
		MaxBytes:     t.request.MaxBytes,
		MaxNodes:     t.request.MaxNodes,

		CreateRequest: t.request,
		CreateTaskID:  selfTaskID,
		CreatingAt:    time.Now(),
		CreatedBy:     "", // TODO: Extract CreatedBy from execCtx
	})
	if err != nil {
		return err
	}

	if quotaMeta == nil {
		return errors.NewNonCancellableErrorf(
			"quota %v of filesystem %v is not accepted",
			t.request.QuotaId,
			t.request.Filesystem.FilesystemId,
		)
	}

	client, err := t.factory.NewClient(ctx, t.request.Filesystem.ZoneId)
	if err != nil {
		return err
	}
	defer client.Close()

	err = client.CreateQuota(
		ctx,
		t.request.Filesystem.FilesystemId,
		t.request.QuotaId,
		t.request.MaxBytes,
		t.request.MaxNodes,
	)
	if err != nil {
		return err
	}

	quotaMeta.CreatedAt = time.Now()
	return t.storage.FilesystemQuotaCreated(ctx, *quotaMeta)
}

func (t *createQuotaTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return deleteQuota(
		ctx,
		t.storage,
		t.factory,
		t.disabledZones,
		t.request.Filesystem,
		t.request.QuotaId,
		execCtx.GetTaskID(),
	)
}

func (t *createQuotaTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *createQuotaTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
