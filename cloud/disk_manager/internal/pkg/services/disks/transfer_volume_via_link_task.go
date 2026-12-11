package disks

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// The non-cancellable transfer keeps the logical disk ID. NBS copies the data,
// transfers leadership, and removes the source.
// An overlay keeps its base checkpoint within a cell. Across cells the target
// is a standalone disk. Placement groups, local volumes, and direct-mirror
// groups are unsupported.
type transferVolumeViaLinkTask struct {
	nbsFactory   nbs.Factory
	cellSelector cells.CellSelector
	storage      resources.Storage
	scheduler    tasks.Scheduler
	poolService  pools.Service
	request      *protos.TransferVolumeViaLinkRequest
	state        *protos.TransferVolumeViaLinkTaskState
}

////////////////////////////////////////////////////////////////////////////////

func transferInterrupted(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		errors.Is(err, errors.NewWrongGenerationError()) ||
		errors.Is(err, errors.NewInterruptExecutionError())
}

func saveVolumeTransferState(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	err := execCtx.SaveState(ctx)
	if err != nil && !transferInterrupted(ctx, err) {
		return errors.NewRetriableErrorf("save transfer state: %v", err)
	}

	return err
}

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) Save() ([]byte, error) {
	return proto.Marshal(t.state)
}

func (t *transferVolumeViaLinkTask) Load(request, state []byte) error {
	t.request = &protos.TransferVolumeViaLinkRequest{}
	if err := proto.Unmarshal(request, t.request); err != nil {
		return err
	}

	t.state = &protos.TransferVolumeViaLinkTaskState{}

	return proto.Unmarshal(state, t.state)
}
