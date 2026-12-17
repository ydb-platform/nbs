package admin

import (
	"fmt"

	"github.com/spf13/cobra"

	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type restoreSnapshotMetadata struct {
	commandWithScheduler
}

func (c *restoreSnapshotMetadata) validate() error {
	if len(c.serverConfig.GetReadOnlySnapshotStorageBackupConfigs()) == 0 {
		return fmt.Errorf("snapshot backup is not configured")
	}

	return nil
}

func (c *restoreSnapshotMetadata) schedule() (string, error) {
	return c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(
			c.ctx,
			"snapshots.RestoreSnapshotMetadata_"+generateID(),
		),
		"snapshots.RestoreSnapshotMetadata",
		"",
		&protos.RestoreSnapshotMetadataRequest{},
	)
}

func (c *restoreSnapshotMetadata) run() error {
	if err := c.validate(); err != nil {
		return err
	}

	if err := c.init(); err != nil {
		return err
	}
	defer c.close()

	taskID, err := c.schedule()
	if err != nil {
		return err
	}

	fmt.Printf("Task: %v\n", taskID)
	return nil
}

func newRestoreSnapshotMetadataCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &restoreSnapshotMetadata{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig,
			serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:   "restore-metadata",
		Short: "Restore all missing snapshot metadata from backup S3",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	return cmd
}
