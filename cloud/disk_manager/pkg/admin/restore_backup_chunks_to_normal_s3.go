package admin

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	cc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	sc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/spf13/cobra"
)

////////////////////////////////////////////////////////////////////////////////

type scheduleRestoreBackupChunksToNormalS3Cmd struct {
	commandWithScheduler
	backupSourceFile string
	backupSource     *backup_config.ReadOnlySnapshotStorageBackupConfig
	sync             bool
	waitClient       internal_client.WaitableClient
}

func (c *scheduleRestoreBackupChunksToNormalS3Cmd) run() error {
	source, err := readRecoveryBackupConfig(c.backupSourceFile)
	if err != nil {
		return err
	}

	c.backupSource = source

	registry := tasks.NewRegistry()
	err = registry.Register(
		"dataplane.RestoreBackupChunksToNormalS3",
		func() tasks.Task { return &restoreBackupChunksDescriptor{} },
	)
	if err != nil {
		return err
	}

	if err = c.initWithRegistry(registry); err != nil {
		return err
	}

	defer c.close()

	ctx, stop := signal.NotifyContext(c.ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	c.ctx = ctx
	if c.sync {
		client, err := internal_client.NewClient(ctx, c.clientConfig)
		if err != nil {
			return err
		}
		defer client.Close()
		c.waitClient = client
	}

	return c.scheduleAndWait(os.Stdout)
}

func (c *scheduleRestoreBackupChunksToNormalS3Cmd) scheduleAndWait(
	output io.Writer,
) error {

	if c.backupSource == nil {
		return fmt.Errorf("backup source is required")
	}

	taskID, err := c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(c.ctx, generateID()),
		"dataplane.RestoreBackupChunksToNormalS3",
		"",
		&protos.RestoreBackupChunksToNormalS3Request{BackupSource: c.backupSource},
	)
	if err != nil {
		return err
	}

	if _, err = fmt.Fprintf(output, "Task: %s\n", taskID); err != nil {
		return err
	}

	if !c.sync {
		return nil
	}

	// Interrupting the CLI only stops waiting; the master keeps running.
	return internal_client.WaitResponse(
		c.ctx,
		c.waitClient,
		taskID,
		&empty.Empty{},
	)
}

func newScheduleRestoreBackupChunksToNormalS3Cmd(
	clientConfig *cc.ClientConfig,
	serverConfig *sc.ServerConfig,
) *cobra.Command {

	c := &scheduleRestoreBackupChunksToNormalS3Cmd{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig, serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:   "schedule-restore-backup-chunks-to-normal-s3",
		Short: "Copy one immutable backup S3 source into normal snapshot S3",
		Long: "Copy and validate chunk objects from one backup source. " +
			"Snapshot metadata, fallback and deletion queues are unchanged. " +
			"Temporary copy inventory is removed after completion. " +
			"Stopping the CLI only stops waiting; copying continues.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.backupSourceFile,
		"backup-source-config",
		"",
		"Read-only backup source protobuf text file; required",
	)
	cmd.Flags().BoolVar(
		&c.sync, "sync", false, "Print the task ID and wait for completion",
	)
	return cmd
}

////////////////////////////////////////////////////////////////////////////////

// Deserializes the master for operation polling without registering execution.
type restoreBackupChunksDescriptor struct {
	tasks.Task
}

func (d *restoreBackupChunksDescriptor) Load(
	request, state []byte,
) error {

	if err := proto.Unmarshal(
		request, &protos.RestoreBackupChunksToNormalS3Request{},
	); err != nil {
		return err
	}

	return proto.Unmarshal(
		state, &protos.RestoreBackupChunksToNormalS3TaskState{},
	)
}

func (d *restoreBackupChunksDescriptor) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (d *restoreBackupChunksDescriptor) GetResponse() proto.Message {
	return &empty.Empty{}
}
