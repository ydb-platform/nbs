package filesystem

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Used both by the delete task and to cancel the create task.
func deleteQuota(
	ctx context.Context,
	storage resources.Storage,
	factory nfs.Factory,
	disabledZones *common.DisabledZones,
	filesystem *protos.FilesystemId,
	quotaID string,
	taskID string,
) error {

	_, err := storage.DeleteFilesystemQuota(
		ctx,
		filesystem.FilesystemId,
		quotaID,
		taskID,
		time.Now(),
	)
	if err != nil {
		return err
	}

	if disabledZones.IsDisabled(filesystem.ZoneId) {
		logging.Warn(
			ctx,
			"Skipping backend deletion of quota %v of filesystem %v: zone %v is disabled",
			quotaID,
			filesystem.FilesystemId,
			filesystem.ZoneId,
		)
		return storage.FilesystemQuotaDeleted(
			ctx,
			filesystem.FilesystemId,
			quotaID,
			time.Now(),
		)
	}

	client, err := factory.NewClient(ctx, filesystem.ZoneId)
	if err != nil {
		return err
	}
	defer client.Close()

	err = client.DeleteQuota(ctx, filesystem.FilesystemId, quotaID)
	if err != nil {
		return err
	}

	return storage.FilesystemQuotaDeleted(
		ctx,
		filesystem.FilesystemId,
		quotaID,
		time.Now(),
	)
}
