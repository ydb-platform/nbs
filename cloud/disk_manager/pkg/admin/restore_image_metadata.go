package admin

import (
	"fmt"

	"github.com/spf13/cobra"

	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
)

////////////////////////////////////////////////////////////////////////////////

type restoreImageMetadata struct {
	commandWithScheduler
}

func (c *restoreImageMetadata) validate() error {
	if len(c.serverConfig.GetReadOnlySnapshotStorageBackupConfigs()) == 0 {
		return fmt.Errorf("image backup is not configured")
	}

	return nil
}

func (c *restoreImageMetadata) schedule() (string, error) {
	return c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(
			c.ctx,
			"images.RestoreImageMetadata_"+generateID(),
		),
		"images.RestoreImageMetadata",
		"",
		&protos.RestoreImageMetadataRequest{},
	)
}

func (c *restoreImageMetadata) run() error {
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

func newRestoreImageMetadataCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &restoreImageMetadata{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig,
			serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:   "restore-metadata",
		Short: "Restore all missing image metadata from backup S3",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	return cmd
}
