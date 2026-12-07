package filesystem

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

type CreateFilesystemTaskState interface {
	GetSelectedCellId() string
}

// Deletes the filesystem that a creation task could have created. The cell is
// selected and saved before the creation, so without a selected cell there is
// nothing to delete.
func deleteCreatedFilesystem(
	ctx context.Context,
	state CreateFilesystemTaskState,
	request *protos.CreateFilesystemRequest,
	cellSelector cells.CellSelector,
	nfsFactory nfs.Factory,
) error {

	cellID := state.GetSelectedCellId()
	if len(cellID) == 0 {
		if cellSelector != nil {
			return nil
		}

		// Without cells the filesystem is created right in the zone.
		cellID = request.Filesystem.ZoneId
	}

	return zones.DeleteFilesystem(
		ctx,
		nfsFactory,
		cellID,
		request.Filesystem.FilesystemId,
	)
}

func SelectCellForFilesystem(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	state CreateFilesystemTaskState,
	request *protos.CreateFilesystemRequest,
	cellSelector cells.CellSelector,
	nfsFactory nfs.Factory,
) (nfs.Client, error) {

	var client nfs.Client
	// Idempotently retrieve cell, where filesystem should be created.
	if len(state.GetSelectedCellId()) > 0 {
		return nfsFactory.NewClient(ctx, state.GetSelectedCellId())
	}

	zoneID := request.Filesystem.ZoneId
	if cellSelector == nil {
		return nfsFactory.NewClient(ctx, zoneID)
	}
	client, err := cellSelector.SelectCellForFilesystem(
		ctx,
		zoneID,
		request.FolderId,
	)
	if err != nil {
		return nil, err
	}

	switch s := state.(type) {
	case *protos.CreateFilesystemTaskState:
		s.SelectedCellId = client.ZoneID()
	case *protos.CreateFilesystemFromSnapshotTaskState:
		s.SelectedCellId = client.ZoneID()
	default:
		return nil, errors.NewNonRetriableErrorf(
			"unsupported proto type: %T",
			state,
		)
	}

	err = execCtx.SaveState(ctx)
	if err != nil {
		return nil, err
	}

	return client, nil
}
