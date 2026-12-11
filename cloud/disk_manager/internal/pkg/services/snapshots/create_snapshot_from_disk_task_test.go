package snapshots

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// The task schedules dataplane.CreateSnapshotFromDisk on every run, and the
// scheduler rejects a request that differs from the stored one. The request
// must therefore stay the same across versions running side by side during a
// rollout, so BlockSize is left for the dataplane task to resolve. The
// snapshot metadata still records it.
func TestCreateSnapshotFromDiskDoesNotPassBlockSizeToDataplane(t *testing.T) {
	env := newSnapshotCreationTestEnv(t, nil, "zone-a-shard1", false)
	client := nbs_mocks.NewClientMock()

	for _, m := range []*mock.Mock{
		&env.storage.Mock,
		&env.scheduler.Mock,
		&client.Mock,
	} {
		m.Test(t)
	}
	t.Cleanup(func() { client.AssertExpectations(t) })

	env.expectDiskLocationChecks(1)
	env.factory.On(
		"GetClient", env.ctx, "zone-a-shard1",
	).Return(client, nil).Once()
	env.execCtx.On("GetTaskID").Return("create").Once()
	client.On("Describe", env.ctx, "disk").Return(
		nbs.DiskParams{BlockSize: 8192},
		nil,
	).Once()

	env.storage.On(
		"CreateSnapshot",
		env.ctx,
		mock.MatchedBy(func(meta resources.SnapshotMeta) bool {
			return meta.ID == "snapshot" && meta.BlockSize == 8192
		}),
	).Return(resources.SnapshotMeta{ID: "snapshot"}, nil).Once()

	client.On(
		"CreateCheckpoint",
		env.ctx,
		nbs.CheckpointParams{
			DiskID:       "disk",
			CheckpointID: "snapshot",
		},
	).Return(nil).Once()

	expectedRequest := &dataplane_protos.CreateSnapshotFromDiskRequest{
		SrcDisk:             env.resolvedDisk,
		SrcDiskCheckpointId: "snapshot",
		DstSnapshotId:       "snapshot",
		UseProxyOverlayDisk: true,
	}

	env.scheduler.On(
		"ScheduleZonalTask",
		mock.Anything,
		"dataplane.CreateSnapshotFromDisk",
		"",
		"zone-a-shard1",
		mock.MatchedBy(
			func(request *dataplane_protos.CreateSnapshotFromDiskRequest) bool {
				return proto.Equal(request, expectedRequest)
			},
		),
	).Return("transfer", nil).Once()

	env.scheduler.On("WaitTask", env.ctx, env.execCtx, "transfer").
		Return(nil, errors.NewInterruptExecutionError()).Once()

	err := env.task.Run(env.ctx, env.execCtx)
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	require.Equal(t, "transfer", env.task.state.DataplaneTaskID)
}
