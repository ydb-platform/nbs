package admin

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

type syncAdminScheduler struct {
	tasks.Scheduler
	continueRecovery bool
	skipChunkCopy    bool
}

func (s *syncAdminScheduler) ScheduleTask(
	_ context.Context,
	taskType string,
	_ string,
	request proto.Message,
) (string, error) {

	if taskType != "dataplane.SyncBackupS3" {
		return "", fmt.Errorf("unexpected task type %s", taskType)
	}

	if r, ok := request.(*protos.SyncBackupS3Request); !ok ||
		len(r.BackupSources) == 0 {
		return "", fmt.Errorf("unexpected request %T", request)
	}

	if request.(*protos.SyncBackupS3Request).GetSkipChunkCopy() !=
		s.skipChunkCopy {
		return "", fmt.Errorf("unexpected skip chunk copy setting")
	}

	if request.(*protos.SyncBackupS3Request).GetContinueRecovery() !=
		s.continueRecovery {
		return "", fmt.Errorf("unexpected continuation setting")
	}

	return "recovery-task", nil
}

type syncAdminWaiter struct {
	operation *disk_manager.Operation
	err       error
	calls     int
}

func (w *syncAdminWaiter) WaitOperation(
	ctx context.Context,
	operationID string,
	callback func(context.Context, *disk_manager.Operation) error,
) (*disk_manager.Operation, error) {

	w.calls++
	if operationID != "recovery-task" {
		return nil, fmt.Errorf("unexpected operation %s", operationID)
	}

	return w.operation, w.err
}

func TestSyncBackupS3AdminWaitResponse(t *testing.T) {
	response, err := ptypes.MarshalAny(&empty.Empty{})
	require.NoError(t, err)
	for _, test := range []struct {
		name             string
		sync             bool
		continueRecovery bool
		skipChunkCopy    bool
		operation        *disk_manager.Operation
		err              error
		wantError        bool
	}{
		{name: "async"},
		{name: "continue recovery", continueRecovery: true},
		{name: "skip chunk copy", skipChunkCopy: true},
		{
			name: "success", sync: true,
			operation: &disk_manager.Operation{
				Done:   true,
				Result: &disk_manager.Operation_Response{Response: response},
			},
		},
		{
			name: "failure", sync: true, wantError: true,
			operation: &disk_manager.Operation{
				Done: true,
				Result: &disk_manager.Operation_Error{
					Error: grpc_status.New(
						grpc_codes.DataLoss, "failed",
					).Proto(),
				},
			},
		},
		{
			name: "interrupted", sync: true,
			err: context.Canceled, wantError: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			waiter := &syncAdminWaiter{
				operation: test.operation, err: test.err,
			}
			command := &scheduleSyncBackupS3Cmd{
				commandWithScheduler: commandWithScheduler{
					ctx: logging.SetLogger(
						context.Background(),
						logging.NewStderrLogger(logging.InfoLevel),
					),
					scheduler: &syncAdminScheduler{
						skipChunkCopy:    test.skipChunkCopy,
						continueRecovery: test.continueRecovery,
					},
				},
				sync: test.sync, waitClient: waiter,
				skipChunkCopy:    test.skipChunkCopy,
				continueRecovery: test.continueRecovery,
				backupSources: []*backup_config.ReadOnlySnapshotStorageBackupConfig{
					syncAdminSourceConfig(),
				},
			}
			var output bytes.Buffer
			err := command.scheduleAndWait(&output)
			require.Equal(t, test.wantError, err != nil)
			require.Equal(t, "Task: recovery-task\n", output.String())
			expectedCalls := 0
			if test.sync {
				expectedCalls = 1
			}

			require.Equal(t, expectedCalls, waiter.calls)
		})
	}
}

func syncAdminSourceConfig() *backup_config.ReadOnlySnapshotStorageBackupConfig {
	return &backup_config.ReadOnlySnapshotStorageBackupConfig{
		S3Config: &persistence_config.S3Config{
			Endpoint: proto.String("http://backup"),
			Region:   proto.String("test"),
		},
		S3Bucket: proto.String("backup"),
	}
}

func TestSyncBackupSourceConfigs(t *testing.T) {
	command := newScheduleSyncBackupS3Cmd(nil, nil)
	require.Nil(t, command.Flags().Lookup("backup-source-config"))
	c := &scheduleSyncBackupS3Cmd{}
	require.Error(t, c.configureSources())
	sources := []*backup_config.ReadOnlySnapshotStorageBackupConfig{
		syncAdminSourceConfig(), syncAdminSourceConfig(),
	}
	c.serverConfig = &server_config.ServerConfig{
		ReadOnlySnapshotStorageBackupConfigs: sources,
	}
	require.NoError(t, c.configureSources())
	require.Equal(t, sources, c.backupSources)
	// Match fallback: read-only sources take precedence over writable backup.
	c.serverConfig.SnapshotStorageBackupConfig =
		&backup_config.SnapshotStorageBackupConfig{
			S3Config: sources[0].S3Config, S3Bucket: proto.String("writable"),
		}
	require.NoError(t, c.configureSources())
	require.Equal(t, sources, c.backupSources)
	c.serverConfig.ReadOnlySnapshotStorageBackupConfigs = nil
	require.NoError(t, c.configureSources())
	require.Len(t, c.backupSources, 1)
	require.Equal(t, "writable", c.backupSources[0].GetS3Bucket())
}

func TestSyncBackupS3SkipChunkCopyFlag(t *testing.T) {
	command := newScheduleSyncBackupS3Cmd(nil, nil)
	value, err := command.Flags().GetBool("skip-chunk-copy")
	require.NoError(t, err)
	require.False(t, value)
	require.NoError(t, command.ParseFlags([]string{"--skip-chunk-copy"}))
	value, err = command.Flags().GetBool("skip-chunk-copy")
	require.NoError(t, err)
	require.True(t, value)
}

func TestSyncBackupS3ContinueRecoveryFlag(t *testing.T) {
	command := newScheduleSyncBackupS3Cmd(nil, nil)
	value, err := command.Flags().GetBool("continue-recovery")
	require.NoError(t, err)
	require.False(t, value)
	require.NoError(t, command.ParseFlags([]string{"--continue-recovery"}))
	value, err = command.Flags().GetBool("continue-recovery")
	require.NoError(t, err)
	require.True(t, value)
	require.Contains(t, command.Long, "with caution")
	require.Contains(t, command.Long, "only at SyncImportChunks or later")
	require.Contains(
		t,
		command.Flags().Lookup("continue-recovery").Usage,
		"SyncImportChunks or later",
	)
}
