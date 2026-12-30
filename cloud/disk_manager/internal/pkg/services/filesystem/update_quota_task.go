package filesystem

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

type updateQuotaTask struct {
	factory nfs.Factory
	request *protos.UpdateQuotaRequest
	state   *protos.UpdateQuotaTaskState
}

func (t *updateQuotaTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *updateQuotaTask) Load(request, state []byte) error {
	t.request = &protos.UpdateQuotaRequest{}
	err := proto.Unmarshal(request, t.request)
	if err != nil {
		return err
	}

	t.state = &protos.UpdateQuotaTaskState{}
	return proto.Unmarshal(state, t.state)
}

func (t *updateQuotaTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	client, err := t.factory.NewClient(ctx, t.request.Filesystem.ZoneId)
	if err != nil {
		return err
	}
	defer client.Close()

	return client.UpdateQuota(
		ctx,
		t.request.Filesystem.FilesystemId,
		t.request.QuotaId,
		t.request.MaxBytes,
		t.request.MaxNodes,
	)
}

func (t *updateQuotaTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	return nil
}

func (t *updateQuotaTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *updateQuotaTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
