package snapshots

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	cells_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

// The durability of the request goes to the record of the snapshot, where the
// storage keeps it.
func TestCreateSnapshotPassesDurabilityToStorage(t *testing.T) {
	for _, durability := range []types.SnapshotDurability{
		types.SnapshotDurability_SNAPSHOT_DURABILITY_DEFAULT,
		types.SnapshotDurability_SNAPSHOT_DURABILITY_STANDARD,
		types.SnapshotDurability_SNAPSHOT_DURABILITY_HIGH,
	} {
		t.Run(durability.String(), func(t *testing.T) {
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.WarnLevel),
			)
			storage := resources_mocks.NewStorageMock()
			nbsFactory := nbs_mocks.NewFactoryMock()
			cellSelector := cells_mocks.NewCellSelectorMock()
			execCtx := tasks_mocks.NewExecutionContextMock()
			client := nbs_mocks.NewClientMock()

			request := &protos.CreateSnapshotFromDiskRequest{
				SrcDisk:       &types.Disk{ZoneId: "zone-a", DiskId: "disk"},
				DstSnapshotId: "snapshot",
				Durability:    durability,
			}
			task := &createSnapshotFromDiskTask{
				storage:      storage,
				nbsFactory:   nbsFactory,
				cellSelector: cellSelector,
				request:      request,
				state:        &protos.CreateSnapshotFromDiskTaskState{},
			}
			disk := &types.Disk{ZoneId: "zone-a-shard1", DiskId: "disk"}
			expectedErr := fmt.Errorf("stop after the record is created")

			cellSelector.On(
				"ReplaceZoneIdWithCellIdInDiskMeta",
				ctx,
				storage,
				request.SrcDisk,
			).Return(disk, nil).Once()
			nbsFactory.On(
				"GetClient", ctx, "zone-a-shard1",
			).Return(client, nil).Once()
			execCtx.On("GetTaskID").Return("create").Once()
			client.On(
				"Describe", ctx, "disk",
			).Return(nbs.DiskParams{}, nil).Once()
			storage.On(
				"CreateSnapshot",
				ctx,
				mock.MatchedBy(func(meta resources.SnapshotMeta) bool {
					return meta.ID == "snapshot" && meta.Durability == durability
				}),
			).Return(resources.SnapshotMeta{}, expectedErr).Once()

			err := task.Run(ctx, execCtx)

			require.Same(t, expectedErr, err)
			mock.AssertExpectationsForObjects(
				t,
				storage,
				nbsFactory,
				cellSelector,
				execCtx,
				client,
			)
		})
	}
}
