package admin

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

func TestRestoreSnapshotRequest(t *testing.T) {
	for _, kind := range []string{"snapshot", "image"} {
		c := &scheduleRestoreSnapshotDataTaskCmd{
			recoveryID: "recovery", backupSource: syncAdminSourceConfig(),
			snapshotID: "snapshot",
			diskID:     "disk",
			kind:       kind,
		}
		request, err := c.request()
		require.NoError(t, err)
		require.Equal(t, "snapshot", request.SnapshotId)
		require.Equal(t, "disk", request.DiskId)

		if kind == "image" {
			require.Equal(t, dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE, request.Kind)
		} else {
			require.Equal(t, dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT, request.Kind)
		}
	}

	for _, c := range []scheduleRestoreSnapshotDataTaskCmd{
		{recoveryID: "recovery", backupSource: syncAdminSourceConfig(), snapshotID: "id", kind: "snapshot"},
		{recoveryID: "recovery", backupSource: syncAdminSourceConfig(), snapshotID: "id", kind: "unknown"},
		{recoveryID: "recovery", backupSource: syncAdminSourceConfig(), kind: "image"},
	} {
		_, err := c.request()
		require.Error(t, err)
	}

	c := &scheduleRestoreSnapshotDataTaskCmd{
		recoveryID: "recovery", backupSource: syncAdminSourceConfig(),
		snapshotID: "image",
		kind:       "image",
	}
	_, err := c.request()
	require.NoError(t, err)
}

type restoreTaskScheduler struct {
	tasks.Scheduler
	taskType string
	request  proto.Message
}

func (s *restoreTaskScheduler) ScheduleTask(
	_ context.Context,
	taskType, _ string,
	request proto.Message,
) (string, error) {

	s.taskType = taskType
	s.request = request

	return "task-id", nil
}

func TestScheduleRestoreSnapshotTask(t *testing.T) {
	scheduler := &restoreTaskScheduler{}
	c := &scheduleRestoreSnapshotDataTaskCmd{
		recoveryID: "recovery", backupSource: syncAdminSourceConfig(),
		commandWithScheduler: commandWithScheduler{
			ctx:       context.Background(),
			scheduler: scheduler,
		},
	}
	request := &dataplane_protos.RestoreSnapshotDataRequest{
		SnapshotId: "id",
		Kind:       dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
	}
	id, err := c.schedule(request)
	require.NoError(t, err)
	require.Equal(t, "task-id", id)
	require.Equal(t, "dataplane.RestoreSnapshotDataTask", scheduler.taskType)
	require.Same(t, request, scheduler.request)
}

func TestRestoreSnapshotCommandRejectsInvalidFlags(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"--id", "snapshot"},
		{"--id", "snapshot", "--kind", "unknown"},
	} {
		cmd := newScheduleRestoreSnapshotDataTaskCmd(nil, nil)
		cmd.SetArgs(args)
		require.Error(t, cmd.Execute())
	}
}

func TestRestoreSnapshotCommandIsPrivate(t *testing.T) {
	private := newPrivateCmd(nil, nil)
	command, _, err := private.Find([]string{"schedule-restore-snapshot-data-task"})
	require.NoError(t, err)
	require.Equal(t, "schedule-restore-snapshot-data-task", command.Name())
	require.Same(t, private, command.Parent())

	snapshots := newSnapshotsCmd(nil, nil)
	for _, command := range snapshots.Commands() {
		require.NotEqual(t, "schedule-restore-snapshot-data-task", command.Name())
	}
}
