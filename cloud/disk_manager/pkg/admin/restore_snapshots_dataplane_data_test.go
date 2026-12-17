package admin

import (
	"bytes"
	"context"
	"testing"

	protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

type restoreMasterAdminScheduler struct {
	tasks.Scheduler
	polls   int
	result  *operation.Operation
	pollErr error
}

func (s *restoreMasterAdminScheduler) ScheduleTask(
	_ context.Context,
	kind, _ string,
	request proto.Message,
) (string, error) {

	if kind != "dataplane.RestoreSnapshotsDataplaneData" {
		panic("unexpected task type")
	}

	_ = request.(*protos.RestoreSnapshotsDataplaneDataRequest)
	return "master-id", nil
}

func (s *restoreMasterAdminScheduler) GetOperation(
	_ context.Context,
	_ string,
) (*operation.Operation, error) {

	s.polls++
	return s.result, s.pollErr
}

func TestRestoreMasterAdminAsyncAndSync(t *testing.T) {
	for _, sync := range []bool{false, true} {
		scheduler := &restoreMasterAdminScheduler{
			result: &operation.Operation{Done: true},
		}
		c := &scheduleRestoreSnapshotsDataplaneDataCmd{
			recoveryID: "recovery", backupSource: syncAdminSourceConfig(),
			commandWithScheduler: commandWithScheduler{
				ctx: context.Background(), scheduler: scheduler,
			},
			sync: sync,
		}
		var output bytes.Buffer
		require.NoError(t, c.scheduleAndWait(&output))
		require.Equal(t, "Task: master-id\n", output.String())
		if sync {
			require.Equal(t, 1, scheduler.polls)
		} else {
			require.Zero(t, scheduler.polls)
		}
	}
}

func TestRestoreMasterAdminSyncReportsFailure(t *testing.T) {
	scheduler := &restoreMasterAdminScheduler{
		result: &operation.Operation{
			Done: true,
			Result: &operation.Operation_Error{
				Error: grpc_status.New(grpc_codes.DataLoss, "failed").Proto(),
			},
		},
	}
	c := &scheduleRestoreSnapshotsDataplaneDataCmd{
		recoveryID: "recovery", backupSource: syncAdminSourceConfig(),
		commandWithScheduler: commandWithScheduler{
			ctx: context.Background(), scheduler: scheduler,
		},
		sync: true,
	}
	var output bytes.Buffer
	require.Error(t, c.scheduleAndWait(&output))
	require.Equal(t, "Task: master-id\n", output.String())
}

func TestRestoreMasterCommandIsPrivate(t *testing.T) {
	private := newPrivateCmd(nil, nil)
	cmd, _, err := private.Find(
		[]string{"schedule-restore-snapshots-dataplane-data"},
	)
	require.NoError(t, err)
	require.Same(t, private, cmd.Parent())
	require.Equal(t, "false", cmd.Flags().Lookup("sync").DefValue)
}
