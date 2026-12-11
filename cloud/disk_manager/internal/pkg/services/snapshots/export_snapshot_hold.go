package snapshots

import (
	"context"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/common"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// The export task holds the snapshot until it ends.
type snapshotExportHold struct {
	task *exportSnapshotTask
}

func (h *snapshotExportHold) IsExclusive() bool {
	return h.task.state.GetHoldResource()
}

func (h *snapshotExportHold) IgnoreRetryLimit() bool {
	return false
}

func (h *snapshotExportHold) Lock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	err := h.task.storage.HoldSnapshotForExport(
		ctx,
		tx,
		h.task.request.GetSnapshotId(),
		taskID,
	)
	return common.NewPublicExportHoldError(err, "snapshot")
}

func (h *snapshotExportHold) Unlock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	return h.task.storage.ReleaseSnapshotForExport(
		ctx,
		tx,
		h.task.request.GetSnapshotId(),
		taskID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func newExportSnapshotTask(
	scheduler tasks.Scheduler,
	storage resources.Storage,
	config *server_config.ExportConfig,
) tasks.Task {

	task := &exportSnapshotTask{
		scheduler: scheduler,
		storage:   storage,
		config:    config,
	}
	return tasks.NewExclusiveAccessTask(task, &snapshotExportHold{task: task})
}
