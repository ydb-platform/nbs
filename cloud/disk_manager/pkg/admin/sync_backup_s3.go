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

type scheduleSyncBackupS3Cmd struct {
	commandWithScheduler
	backupSources    []*backup_config.ReadOnlySnapshotStorageBackupConfig
	continueRecovery bool
	skipChunkCopy    bool
	sync             bool
	waitClient       internal_client.WaitableClient
}

func (c *scheduleSyncBackupS3Cmd) run() error {
	if err := c.configureSources(); err != nil {
		return err
	}

	registry := tasks.NewRegistry()
	err := registry.Register(
		"dataplane.SyncBackupS3",
		func() tasks.Task { return &syncBackupS3Descriptor{} },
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

func (c *scheduleSyncBackupS3Cmd) scheduleAndWait(
	output io.Writer,
) error {

	if len(c.backupSources) == 0 {
		return fmt.Errorf("at least one backup source is required")
	}

	taskID, err := c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(c.ctx, generateID()),
		"dataplane.SyncBackupS3",
		"",
		&protos.SyncBackupS3Request{
			BackupSources:    c.backupSources,
			SkipChunkCopy:    c.skipChunkCopy,
			ContinueRecovery: c.continueRecovery,
		},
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

func newScheduleSyncBackupS3Cmd(
	clientConfig *cc.ClientConfig,
	serverConfig *sc.ServerConfig,
) *cobra.Command {

	c := &scheduleSyncBackupS3Cmd{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig, serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:     "schedule-sync-backup-s3",
		Aliases: []string{"schedule_sync_backup_s3"},
		Short: "Copy backup S3 chunks and import snapshot " +
			"metadata into normal storage",
		Long: "Copy chunks from immutable backup S3, restore " +
			"metadata into temporary tables, " +
			"publish it preserving deletion tombstones, " +
			"disable fallback and release postponed " +
			"deletions. " +
			"New snapshots must not reference backup chunks. " +
			"This task does not delete backup S3 objects. " +
			"Stopping the CLI only stops waiting; recovery continues. " +
			"--continue-recovery is normally unnecessary and must be used " +
			"with caution. Continuation is supported only at SyncImportChunks " +
			"or later, after metadata restoration and reference finalization " +
			"have finished. Earlier phases are rejected. " +
			"Stop previous executions and child tasks, inspect " +
			"their side effects, and ensure the supplied parameters and " +
			"retained data permit continuation. Previous task progress and " +
			"child-task identities are not copied.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().BoolVar(
		&c.continueRecovery,
		"continue-recovery",
		false,
		"Continue unfinished recovery at SyncImportChunks or later; "+
			"normally unnecessary, use with caution",
	)
	cmd.Flags().BoolVar(
		&c.skipChunkCopy,
		"skip-chunk-copy",
		false,
		"Skip chunk copying; all backup chunks must already exist in normal S3",
	)
	cmd.Flags().BoolVar(
		&c.sync, "sync", false, "Print the task ID and wait for completion",
	)
	return cmd
}

////////////////////////////////////////////////////////////////////////////////

// Deserializes the master for operation polling without registering execution.
type syncBackupS3Descriptor struct {
	tasks.Task
}

func (d *syncBackupS3Descriptor) Load(
	request, state []byte,
) error {

	if err := proto.Unmarshal(
		request, &protos.SyncBackupS3Request{},
	); err != nil {
		return err
	}

	return proto.Unmarshal(
		state, &protos.SyncBackupS3TaskState{},
	)
}

func (d *syncBackupS3Descriptor) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (d *syncBackupS3Descriptor) GetResponse() proto.Message {
	return &empty.Empty{}
}

// Capture the configured fallback sources in the request so source indices
// remain stable across worker restarts and later configuration changes.
func (c *scheduleSyncBackupS3Cmd) configureSources() error {
	c.backupSources = c.serverConfig.GetReadOnlySnapshotStorageBackupConfigs()
	if len(c.backupSources) == 0 {
		if source := c.serverConfig.GetSnapshotStorageBackupConfig(); source != nil {
			c.backupSources = []*backup_config.ReadOnlySnapshotStorageBackupConfig{{
				S3Config: source.S3Config, S3Bucket: source.S3Bucket,
				S3KeyPrefix: source.S3KeyPrefix,
				KekFile:     source.KekFile, KekId: source.KekId,
			}}
		}
	}

	if len(c.backupSources) == 0 {
		return fmt.Errorf("at least one configured backup source is required")
	}

	return nil
}
