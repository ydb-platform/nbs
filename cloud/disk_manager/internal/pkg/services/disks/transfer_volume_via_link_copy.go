package disks

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

const volumeLinkStatusPollPeriod = time.Second

////////////////////////////////////////////////////////////////////////////////

func (t *transferVolumeViaLinkTask) copyVolume(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	meta *resources.DiskMeta,
) error {

	if err := t.prepare(ctx, execCtx, meta); err != nil {
		return err
	}

	if t.state.Status == string(nbs.VolumeLinkStatusCompleted) {
		return t.finish(ctx, execCtx)
	}

	link := t.volumeLink()
	source, err := t.nbsFactory.GetClient(ctx, link.LeaderCellID)
	if err != nil {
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
			return errors.NewRetriableErrorf(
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

	if t.state.Step == protos.TransferStep_WaitForLink {
		return errors.NewNonRetriableErrorf(
			"volume link %q disappeared",
			t.state.LinkUUID,
		)
	}

	if err := t.ensureTarget(ctx, execCtx, link); err != nil {
		return err
	}

	err := t.saveIntent(ctx, execCtx, protos.TransferStep_CreateLink)
	if err != nil {
		return err
	}

	// The SDK may retry after a lost reply. Even a final rejection cannot
	// prove that the first request had no effect.
	if err := source.CreateVolumeLink(ctx, link); err != nil {
		return err
	}

	t.state.Step = protos.TransferStep_WaitForLink

	return saveVolumeTransferState(ctx, execCtx)
}

func (t *transferVolumeViaLinkTask) updateLinkStatus(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
	info nbs.VolumeLinkInfo,
) error {

	if t.state.Step == protos.TransferStep_PrepareTarget {
		t.state.RecoveryRequired = true
		return errors.NewNonRetriableErrorf(
			"received link status %q without this task's persisted create intent",
			info.Status,
		)
	}

	if info.LinkUUID == "" {
		return errors.NewNonRetriableErrorf(
			"volume link status %q has no UUID",
			info.Status,
		)
	}

	if t.state.LinkUUID != "" && t.state.LinkUUID != info.LinkUUID {
		return errors.NewNonRetriableErrorf(
			"unexpected volume link UUID %q (expected %q)",
			info.LinkUUID,
			t.state.LinkUUID,
		)
	}

	status := string(info.Status)
	recoveryRequired := t.state.RecoveryRequired ||
		info.Status == nbs.VolumeLinkStatusError
	if t.state.LinkUUID == info.LinkUUID &&
		t.state.Status == status && t.state.ErrorMessage == info.ErrorMessage &&
		t.state.RecoveryRequired == recoveryRequired {

		return nil
	}

	t.state.Step = protos.TransferStep_WaitForLink
	t.state.LinkUUID = info.LinkUUID
	t.state.Status = status
	t.state.ErrorMessage = info.ErrorMessage
	t.state.RecoveryRequired = recoveryRequired

	return saveVolumeTransferState(ctx, execCtx)
}
