package admin

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	cc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	sc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/spf13/cobra"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

type scheduleRestoreSnapshotsDataplaneDataCmd struct {
	commandWithScheduler
	backupSourceFile string
	backupSource     *backup_config.ReadOnlySnapshotStorageBackupConfig
	sync             bool
	recoveryID       string
}

func (c *scheduleRestoreSnapshotsDataplaneDataCmd) run() error {
	source, err := readRecoveryBackupConfig(c.backupSourceFile)
	if err != nil {
		return err
	}
	c.backupSource = source

	registry := tasks.NewRegistry()
	err = registry.Register(
		"dataplane.RestoreSnapshotsDataplaneData",
		func() tasks.Task { return &restoreSnapshotsDataplaneDataDescriptor{} },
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
	return c.scheduleAndWait(os.Stdout)
}

func (c *scheduleRestoreSnapshotsDataplaneDataCmd) scheduleAndWait(
	output io.Writer,
) error {

	if c.recoveryID == "" {
		return fmt.Errorf("recovery ID is required")
	}

	taskID, err := c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(c.ctx, generateID()),
		"dataplane.RestoreSnapshotsDataplaneData",
		"",
		&protos.RestoreSnapshotsDataplaneDataRequest{
			RecoveryId: c.recoveryID, BackupSource: c.backupSource,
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
	for {
		op, err := c.scheduler.GetOperation(c.ctx, taskID)
		if err != nil {
			return err
		}

		if op.Done {
			if op.GetError() != nil {
				return grpc_status.FromProto(op.GetError()).Err()
			}

			return nil
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return c.ctx.Err()
		case <-timer.C:
		}
	}
}

func newScheduleRestoreSnapshotsDataplaneDataCmd(
	clientConfig *cc.ClientConfig,
	serverConfig *sc.ServerConfig,
) *cobra.Command {

	c := &scheduleRestoreSnapshotsDataplaneDataCmd{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig, serverConfig,
		),
	}
	cmd := &cobra.Command{
		Use:     "schedule-restore-snapshots-dataplane-data",
		Aliases: []string{"schedule_restore_snapshots_dataplane_data"},
		Short:   "Restore all snapshot and image metadata from backup S3",
		Long: "Restore snapshots and chunk maps into temporary tables. " +
			"SyncBackupS3 calculates chunk reference counts " +
			"after metadata restoration. " +
			"Restore only into the temporary tables of the " +
			"specified recovery. " +
			"Run only one master at a time.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}
	cmd.Flags().StringVar(
		&c.backupSourceFile, "backup-source-config", "",
		"Read-only backup source protobuf text file; required",
	)
	cmd.Flags().StringVar(
		&c.recoveryID, "recovery-id", "", "Recovery task ID; required",
	)
	cmd.Flags().BoolVar(
		&c.sync, "sync", false, "Print the task ID and wait for completion",
	)
	return cmd
}

////////////////////////////////////////////////////////////////////////////////

// Deserializes the master for operation polling without registering execution.
type restoreSnapshotsDataplaneDataDescriptor struct {
	tasks.Task
}

func (d *restoreSnapshotsDataplaneDataDescriptor) Load(
	request, state []byte,
) error {

	if err := proto.Unmarshal(
		request, &protos.RestoreSnapshotsDataplaneDataRequest{},
	); err != nil {
		return err
	}

	return proto.Unmarshal(
		state, &protos.RestoreSnapshotsDataplaneDataTaskState{},
	)
}

func (d *restoreSnapshotsDataplaneDataDescriptor) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (d *restoreSnapshotsDataplaneDataDescriptor) GetResponse() proto.Message {
	return &empty.Empty{}
}
