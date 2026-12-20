package filesystem

import (
	"context"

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

type deleteQuotaTask struct {
	storage       resources.Storage
	factory       nfs.Factory
	disabledZones *common.DisabledZones
	request       *protos.DeleteQuotaRequest
	state         *protos.DeleteQuotaTaskState
}

func (t *deleteQuotaTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *deleteQuotaTask) Load(request, state []byte) error {
	t.request = &protos.DeleteQuotaRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.DeleteQuotaTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *deleteQuotaTask) deleteQuota(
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

func (t *deleteQuotaTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	err := t.deleteQuota(ctx, execCtx)
	if err != nil {
		return errors.NewRetriableErrorWithIgnoreRetryLimit(err)
	}

	return nil
}

func (t *deleteQuotaTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return t.deleteQuota(ctx, execCtx)
}

func (t *deleteQuotaTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *deleteQuotaTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
