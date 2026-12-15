package disks

import (
	"context"
	"strings"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

const (
	TransferVolumeViaLinkTaskType = "disks.TransferVolumeViaLink"
	volumeLinkStatusPollPeriod    = time.Second
)

// The non-cancellable transfer keeps the logical disk ID. NBS copies the data,
// hands over leadership and removes the source. DM holds the disk lock until
// it has reconciled the physical target and committed the catalog change.
//
// Placement groups, local volumes and direct-mirror groups are unsupported.
// The adapter creates a standalone target, including for overlay sources.
// A delayed NBS delete for an older fill generation must not remove a new
// follower that reuses the physical ID.
// NBS does not resolve a second "-copy" suffix for a logical ID ending in it.
type transferVolumeViaLinkTask struct {
	nbsFactory   nbs.Factory
	cellSelector cells.CellSelector
	storage      resources.Storage
	scheduler    tasks.Scheduler
	request      *protos.TransferVolumeViaLinkRequest
	state        *protos.TransferVolumeViaLinkTaskState
}

////////////////////////////////////////////////////////////////////////////////

func validateVolumeTransferRequest(req *protos.TransferVolumeViaLinkRequest) error {
	if req.GetLogicalDiskId() == "" {
		return errors.NewNonRetriableErrorf("logical disk ID must be specified")
	}

	if req.GetExpectedSourceCreateTaskId() == "" ||
		req.GetExpectedSourceCellId() == "" {

		return errors.NewNonRetriableErrorf(
			"expected source disk identity must be specified",
		)
	}

	return nil
}

func volumeLinkDiskID(disk *types.Disk) *disk_manager.DiskId {
	if disk == nil {
		return nil
	}

	return &disk_manager.DiskId{ZoneId: disk.ZoneId, DiskId: disk.DiskId}
}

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

func (t *transferVolumeViaLinkTask) volumeLink() nbs.VolumeLink {
	return nbs.VolumeLink{
		LeaderDiskID:   t.state.GetSrcDisk().GetDiskId(),
		LeaderCellID:   t.state.GetSrcDisk().GetZoneId(),
		FollowerDiskID: t.state.GetDstDisk().GetDiskId(),
		FollowerCellID: t.state.GetDstDisk().GetZoneId(),
	}
}

func (t *transferVolumeViaLinkTask) lockDisk(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) (*resources.DiskMeta, error) {

	// Preparation holds the execution-context mutex. Capture the task ID first.
	params := resources.LockDiskParams{
		DiskID: t.request.LogicalDiskId,
		TaskID: execCtx.GetTaskID(),
	}

	wasLocked := t.state.DiskLocked
	t.state.DiskLocked = true
	var meta *resources.DiskMeta
	var lockErr error
	err := execCtx.SaveStateWithPreparation(
		ctx,
		func(ctx context.Context, tx *persistence.Transaction) error {
			meta, lockErr = t.storage.LockDisk(ctx, tx, params)
			return lockErr
		},
	)
	if err != nil {
		t.state.DiskLocked = wasLocked
		if transferInterrupted(ctx, err) {
			return nil, err
		}

		if errors.Is(lockErr, errors.NewEmptyNonRetriableError()) ||
			errors.IsNonCancellable(lockErr) {

			// A resumed owner must reconcile a missing/replaced catalog row
			// before touching a physical volume saved by its old execution.
			if wasLocked {
				t.state.RecoveryRequired = true
			}

			return nil, lockErr
		}

		return nil, errors.NewRetriableErrorf("lock disk %q: %v", params.DiskID, err)
	}

	// Scheduling and execution can be separated by a migration or recreation.
	if meta == nil || meta.CreateTaskID != t.request.ExpectedSourceCreateTaskId ||
		meta.ZoneID != t.request.ExpectedSourceCellId {

		if wasLocked {
			t.state.RecoveryRequired = true
		}

		return nil, errors.NewNonRetriableErrorf(
			"source disk %q changed after transfer was scheduled",
			params.DiskID,
		)
	}

	return meta, nil
}

func (t *transferVolumeViaLinkTask) prepare(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	meta *resources.DiskMeta,
) error {

	logicalID := t.request.LogicalDiskId
	if meta.CreatedAt.IsZero() || meta.DeleteTaskID != "" {
		return errors.NewNonRetriableErrorf("disk %q is not ready", logicalID)
	}

	if meta.PlacementGroupID != "" {
		return errors.NewNonRetriableErrorf(
			"placement-group disks are not supported by link transfers yet",
		)
	}

	srcCell := meta.ZoneID
	dstCell := t.request.GetDstCellId()
	if dstCell == "" {
		dstCell = srcCell
	}

	if srcCell == dstCell && strings.HasSuffix(logicalID, "-copy") {
		return errors.NewNonRetriableErrorf(
			"same-cell transfers of logical disk IDs ending in -copy are not supported",
		)
	}

	if !t.nbsFactory.HasClient(srcCell) || !t.nbsFactory.HasClient(dstCell) {
		return errors.NewNonRetriableErrorf(
			"source or destination cell is not configured: %q, %q",
			srcCell,
			dstCell,
		)
	}

	if zoneID := t.request.GetZoneId(); zoneID != "" {
		if (srcCell != zoneID && !t.cellSelector.ZoneContainsCell(zoneID, srcCell)) ||
			(dstCell != zoneID && !t.cellSelector.ZoneContainsCell(zoneID, dstCell)) {

			return errors.NewNonRetriableErrorf(
				"source and destination cells must belong to zone %q",
				zoneID,
			)
		}
	}

	if !t.cellSelector.CellsShareZone(srcCell, dstCell) {
		return errors.NewNonRetriableErrorf(
			"source and destination cells must belong to the same public zone",
		)
	}

	source, err := t.nbsFactory.GetClient(ctx, srcCell)
	if err != nil {
		return err
	}

	params, err := source.Describe(ctx, logicalID)
	if err != nil {
		return err
	}

	// Toggle L / L-copy only in the same cell. A transfer to another cell
	// uses the catalog name even when NBS resolved the source to L-copy.
	targetID := logicalID
	if srcCell == dstCell && params.DiskID == logicalID {
		targetID += "-copy"
	}

	link := nbs.VolumeLink{
		LeaderDiskID:   params.DiskID,
		LeaderCellID:   srcCell,
		FollowerDiskID: targetID,
		FollowerCellID: dstCell,
	}

	if err := link.Validate(); err != nil {
		return err
	}

	t.state.SrcDisk = &types.Disk{ZoneId: srcCell, DiskId: params.DiskID}
	t.state.DstDisk = &types.Disk{ZoneId: dstCell, DiskId: targetID}
	t.state.Kind = params.Kind
	t.state.BlockSize = params.BlockSize
	t.state.BlocksCount = params.BlocksCount
	return saveVolumeTransferState(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	meta, err := t.lockDisk(ctx, execCtx)
	if err != nil {
		return err
	}

	if t.state.SrcDisk == nil || t.state.DstDisk == nil {
		if err := t.prepare(ctx, execCtx, meta); err != nil {
			return err
		}
	}

	link := t.volumeLink()
	if err := link.Validate(); err != nil {
		return err
	}

	if t.state.Status == string(nbs.VolumeLinkStatusCompleted) {
		return t.finish(ctx, execCtx)
	}

	source, err := t.nbsFactory.GetClient(ctx, link.LeaderCellID)
	if err != nil {
		return err
	}

	if err := t.ensureTarget(ctx, execCtx, link); err != nil {
		return err
	}

	for {
		info, err := source.GetVolumeLinkInfo(ctx, link)
		if err != nil {
			return err
		}

		if info.Status == nbs.VolumeLinkStatusNotFound {
			if err := t.createLink(ctx, execCtx, source, link); err != nil {
				return err
			}

			continue
		}

		if err := t.updateLinkStatus(ctx, execCtx, info); err != nil {
			return err
		}

		switch info.Status {
		case nbs.VolumeLinkStatusCompleted:
			return t.finish(ctx, execCtx)
		case nbs.VolumeLinkStatusError:
			return errors.NewNonRetriableErrorf(
				"volume link %q failed: %s",
				info.LinkUUID,
				info.ErrorMessage,
			)
		case nbs.VolumeLinkStatusPreparing,
			nbs.VolumeLinkStatusLeadershipTransferring,
			nbs.VolumeLinkStatusLeadershipTransferred:
		default:
			return errors.NewNonRetriableErrorf(
				"unexpected volume link status %q",
				info.Status,
			)
		}

		timer := time.NewTimer(volumeLinkStatusPollPeriod)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (t *transferVolumeViaLinkTask) createLink(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	source nbs.Client,
	link nbs.VolumeLink,
) error {

	if t.state.LinkCreated {
		return errors.NewNonRetriableErrorf(
			"volume link %q disappeared",
			t.state.LinkUUID,
		)
	}

	if !t.state.LinkCreationStarted {
		t.state.LinkCreationStarted = true
		if err := saveVolumeTransferState(ctx, execCtx); err != nil {
			// No RPC was sent. The runner may serialize this state again.
			t.state.LinkCreationStarted = false
			return err
		}
	}

	// The SDK may retry after a lost reply. Even a final rejection cannot
	// prove that the first request had no effect.
	if err := source.CreateVolumeLink(ctx, link); err != nil {
		return err
	}

	t.state.LinkCreated = true
	return saveVolumeTransferState(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) updateLinkStatus(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	info nbs.VolumeLinkInfo,
) error {

	if !t.state.LinkCreationStarted {
		t.state.RecoveryRequired = true
		return errors.NewNonRetriableErrorf(
			"received link status %q without this task's persisted create intent",
			info.Status,
		)
	}

	if info.LinkUUID == "" ||
		(t.state.LinkUUID != "" && t.state.LinkUUID != info.LinkUUID) {

		return errors.NewNonRetriableErrorf(
			"unexpected volume link UUID %q (expected %q)",
			info.LinkUUID,
			t.state.LinkUUID,
		)
	}

	status := string(info.Status)
	if t.state.LinkCreated && t.state.LinkUUID == info.LinkUUID &&
		t.state.Status == status && t.state.ErrorMessage == info.ErrorMessage {

		return nil
	}

	t.state.LinkCreated = true
	t.state.LinkUUID = info.LinkUUID
	t.state.Status = status
	t.state.ErrorMessage = info.ErrorMessage
	return saveVolumeTransferState(ctx, execCtx)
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

func (t *transferVolumeViaLinkTask) IgnoreRetryLimit() bool {
	// Keep the lock owner runnable until it finishes or rolls back.
	return true
}

func (t *transferVolumeViaLinkTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	if err := validateVolumeTransferRequest(t.request); err != nil {
		return errors.NewNonCancellableError(err)
	}

	if !execCtx.IsNonCancellable() {
		return errors.NewNonCancellableErrorf(
			"%s must be scheduled as non-cancellable",
			TransferVolumeViaLinkTaskType,
		)
	}

	if t.state.FailurePending {
		return t.cleanupAndFail(ctx, execCtx)
	}

	if t.state.LockReleased {
		return nil
	}

	err := t.run(ctx, execCtx)
	if err == nil || transferInterrupted(ctx, err) || errors.CanRetry(err) {
		return err
	}

	if !t.state.DiskLocked {
		return errors.NewNonCancellableError(err)
	}

	if t.state.LinkCreationStarted || t.state.LinkCreated ||
		t.state.RecoveryRequired ||
		t.state.Status == string(nbs.VolumeLinkStatusCompleted) {

		return t.recoveryError(ctx, execCtx, "volume transfer", err)
	}

	t.state.FailurePending = true
	t.state.ErrorMessage = errors.ErrorForTracing(err)
	if err := saveVolumeTransferState(ctx, execCtx); err != nil {
		return err
	}

	return t.cleanupAndFail(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) Cancel(
	context.Context,
	tasks.ExecutionContext,
) error {

	return errors.NewNonCancellableErrorf(
		"%s does not support cancellation yet",
		TransferVolumeViaLinkTaskType,
	)
}

func (t *transferVolumeViaLinkTask) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &disk_manager.TransferVolumeViaLinkMetadata{
		LinkUuid:         t.state.LinkUUID,
		Status:           t.state.Status,
		LogicalDiskId:    t.request.LogicalDiskId,
		SrcDisk:          volumeLinkDiskID(t.state.SrcDisk),
		DstDisk:          volumeLinkDiskID(t.state.DstDisk),
		ErrorMessage:     t.state.ErrorMessage,
		RecoveryRequired: t.state.RecoveryRequired,
	}, nil
}

func (t *transferVolumeViaLinkTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
