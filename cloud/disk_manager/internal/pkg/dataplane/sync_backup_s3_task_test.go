package dataplane

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"
)

type syncSourceScheduler struct {
	tasks.Scheduler
	calls      int
	failSecond bool
}

func (s *syncSourceScheduler) ScheduleTask(
	context.Context, string, string, proto.Message,
) (string, error) {

	s.calls++
	if s.failSecond && s.calls == 2 {
		return "", fmt.Errorf("interrupted")
	}

	return "child", nil
}

func (s *syncSourceScheduler) WaitTaskEnded(context.Context, string) error {
	return nil
}

func (s *syncSourceScheduler) GetOperation(
	context.Context, string,
) (*operation.Operation, error) {

	return &operation.Operation{Done: true}, nil
}

type syncSourceExecution struct {
	tasks.ExecutionContext
	task  *syncBackupS3Task
	saved []byte
}

func (e *syncSourceExecution) GetTaskID() string { return "recovery" }

func (e *syncSourceExecution) SaveState(context.Context) error {
	var err error
	e.saved, err = e.task.Save()
	return err
}

func TestSyncBackupS3PersistsCompletedSources(t *testing.T) {
	for _, metadata := range []bool{false, true} {
		t.Run(fmt.Sprint(metadata), func(t *testing.T) {
			scheduler := &syncSourceScheduler{failSecond: true}
			task := &syncBackupS3Task{
				recoveryID: "recovery",
				scheduler:  scheduler,
				request: &protos.SyncBackupS3Request{
					BackupSources: []*backup_config.ReadOnlySnapshotStorageBackupConfig{
						restoreTestBackupConfig(), restoreTestBackupConfig(),
					},
				},
				state: &protos.SyncBackupS3TaskState{},
			}
			exec := &syncSourceExecution{task: task}
			require.Error(t, task.runBackupRestorationTasks(
				context.Background(), exec, metadata,
			))
			require.Equal(t, 2, scheduler.calls)
			request, err := proto.Marshal(task.request)
			require.NoError(t, err)
			require.NoError(t, task.Load(request, exec.saved))
			scheduler.failSecond = false
			require.NoError(t, task.runBackupRestorationTasks(
				context.Background(), exec, metadata,
			))
			if metadata {
				require.Equal(t, 4, scheduler.calls)
			} else {
				require.Equal(t, 3, scheduler.calls)
				require.Equal(t, []uint32{0, 1},
					task.state.CompletedChunkCopySourceIndices,
				)
			}
		})
	}
}

func TestSyncBackupS3ValidatesSourcesInRun(t *testing.T) {
	task := &syncBackupS3Task{batchSize: 1}
	require.NoError(t, task.Load(nil, nil))
	require.Error(t, task.Run(context.Background(), nil))
	source := restoreTestBackupConfig()
	source.KekId = proto.String("missing-key-file")
	request, err := proto.Marshal(&protos.SyncBackupS3Request{
		BackupSources: []*backup_config.ReadOnlySnapshotStorageBackupConfig{source},
	})
	require.NoError(t, err)
	require.NoError(t, task.Load(request, nil))
	require.Error(t, task.Run(context.Background(), nil))
}

func TestSyncBackupS3ControlplaneDescriptor(t *testing.T) {
	registry := tasks.NewRegistry()
	require.NoError(t, Register(context.Background(), registry, nil))
	task, err := registry.NewTask("dataplane.SyncBackupS3")
	require.NoError(t, err)
	require.NoError(t, task.Load(nil, nil))
	_, err = task.GetMetadata(context.Background())
	require.NoError(t, err)
	require.NotNil(t, task.GetResponse())
}
