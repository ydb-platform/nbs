package images

import (
	"context"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/common"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// The export task holds the image until it ends.
type imageExportHold struct {
	task *exportImageTask
}

func (h *imageExportHold) IsExclusive() bool {
	return h.task.state.GetHoldResource()
}

func (h *imageExportHold) IgnoreRetryLimit() bool {
	return false
}

func (h *imageExportHold) Lock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	err := h.task.storage.HoldImageForExport(
		ctx,
		tx,
		h.task.request.GetImageId(),
		taskID,
	)
	return common.NewPublicExportHoldError(err, "image")
}

func (h *imageExportHold) Unlock(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
) error {

	return h.task.storage.ReleaseImageForExport(
		ctx,
		tx,
		h.task.request.GetImageId(),
		taskID,
	)
}

////////////////////////////////////////////////////////////////////////////////

func newExportImageTask(
	scheduler tasks.Scheduler,
	storage resources.Storage,
	config *server_config.ExportConfig,
) tasks.Task {

	task := &exportImageTask{
		scheduler: scheduler,
		storage:   storage,
		config:    config,
	}
	return tasks.NewExclusiveAccessTask(task, &imageExportHold{task: task})
}
