package filesystem

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func TestDeleteExternalFilesystemTaskWithoutDisabledZones(t *testing.T) {
	ctx := context.Background()
	storage := resources_mocks.NewStorageMock()

	task := &deleteExternalFilesystemTask{
		storage:    storage,
		zonePolicy: zones.NewPolicy(nil),
		request: &protos.DeleteFilesystemRequest{
			Filesystem: &protos.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "filesystem",
			},
		},
		state: &protos.DeleteFilesystemTaskState{},
	}

	err := task.Run(ctx, newExecutionContextMock())
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()), "%v", err)
	mock.AssertExpectationsForObjects(t, storage)
}

func TestDeleteExternalFilesystemTaskZones(t *testing.T) {
	testCases := []struct {
		name         string
		meta         *resources.FilesystemMeta
		disabledZone string
		waits        bool
	}{
		{
			name:         "zone from meta is disabled",
			meta:         &resources.FilesystemMeta{ZoneID: "zone-cell"},
			disabledZone: "zone-cell",
		},
		{
			name:         "zone from request is disabled",
			meta:         nil,
			disabledZone: "zone",
		},
		{
			name:         "request zone does not disable the cell from meta",
			meta:         &resources.FilesystemMeta{ZoneID: "zone-cell"},
			disabledZone: "zone",
			waits:        true,
		},
		{
			name:         "zone is available",
			meta:         &resources.FilesystemMeta{ZoneID: "zone"},
			disabledZone: "other-zone",
			waits:        true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.DebugLevel),
			)
			storage := resources_mocks.NewStorageMock()
			execCtx := newExecutionContextMock()

			task := &deleteExternalFilesystemTask{
				storage: storage,
				zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
					Zones: []string{testCase.disabledZone},
				}),
				request: &protos.DeleteFilesystemRequest{
					Filesystem: &protos.FilesystemId{
						ZoneId:       "zone",
						FilesystemId: "filesystem",
					},
				},
				state: &protos.DeleteFilesystemTaskState{},
			}

			storage.On("GetFilesystemMeta", ctx, "filesystem").
				Return(testCase.meta, nil).Once()

			err := task.Run(ctx, execCtx)
			if testCase.waits {
				require.True(
					t,
					errors.Is(err, errors.NewInterruptExecutionError()),
					"%v",
					err,
				)
			} else {
				require.NoError(t, err)
			}
			mock.AssertExpectationsForObjects(t, storage)
		})
	}
}
