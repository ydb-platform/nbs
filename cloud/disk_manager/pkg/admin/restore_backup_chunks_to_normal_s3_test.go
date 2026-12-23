package admin

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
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

type copyAdminScheduler struct {
	tasks.Scheduler
}

func (s *copyAdminScheduler) ScheduleTask(
	_ context.Context,
	taskType string,
	_ string,
	request proto.Message,
) (string, error) {

	if taskType != "dataplane.RestoreBackupChunksToNormalS3" {
		return "", fmt.Errorf("unexpected task type %s", taskType)
	}

	if r, ok := request.(*protos.RestoreBackupChunksToNormalS3Request); !ok ||
		r.BackupSource == nil {
		return "", fmt.Errorf("unexpected request %T", request)
	}

	return "recovery-task", nil
}

type copyAdminWaiter struct {
	operation *disk_manager.Operation
	err       error
	calls     int
}

func (w *copyAdminWaiter) WaitOperation(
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

func TestRestoreBackupChunksToNormalS3AdminWaitResponse(t *testing.T) {
	response, err := ptypes.MarshalAny(&empty.Empty{})
	require.NoError(t, err)
	for _, test := range []struct {
		name      string
		sync      bool
		operation *disk_manager.Operation
		err       error
		wantError bool
	}{
		{name: "async"},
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
			waiter := &copyAdminWaiter{
				operation: test.operation, err: test.err,
			}
			command := &scheduleRestoreBackupChunksToNormalS3Cmd{
				commandWithScheduler: commandWithScheduler{
					ctx: logging.SetLogger(
						context.Background(),
						logging.NewStderrLogger(logging.InfoLevel),
					),
					scheduler: &copyAdminScheduler{},
				},
				sync: test.sync, waitClient: waiter,
				backupSource: copyAdminSourceConfig(),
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

func copyAdminSourceConfig() *backup_config.ReadOnlySnapshotStorageBackupConfig {
	return &backup_config.ReadOnlySnapshotStorageBackupConfig{
		S3Config: &persistence_config.S3Config{
			Endpoint: proto.String("http://backup"),
			Region:   proto.String("test"),
		},
		S3Bucket: proto.String("backup"),
	}
}

func TestBackupChunksCopySourceConfig(t *testing.T) {
	command := newScheduleRestoreBackupChunksToNormalS3Cmd(nil, nil)
	require.NoError(t, command.ParseFlags([]string{
		"--backup-source-config", "first.txt",
	}))
	filename, err := command.Flags().GetString("backup-source-config")
	require.NoError(t, err)
	require.Equal(t, "first.txt", filename)

	for _, bucket := range []string{"first", "second"} {
		source := copyAdminSourceConfig()
		source.S3Bucket = proto.String(bucket)
		filename := filepath.Join(t.TempDir(), "source.txt")
		require.NoError(t, os.WriteFile(filename,
			[]byte(proto.MarshalTextString(source)), 0600))
		actual, err := readRecoveryBackupConfig(filename)
		require.NoError(t, err)
		require.True(t, proto.Equal(source, actual))
	}

	_, err = readRecoveryBackupConfig("")
	require.Error(t, err)
	filename = filepath.Join(t.TempDir(), "invalid.txt")
	require.NoError(t, os.WriteFile(filename, []byte("invalid"), 0600))
	_, err = readRecoveryBackupConfig(filename)
	require.Error(t, err)
}
