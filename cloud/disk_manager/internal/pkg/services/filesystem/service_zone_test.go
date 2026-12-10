package filesystem

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/config"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	task_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

func TestFilesystemServiceZoneValidation(t *testing.T) {
	ctx := context.Background()
	for _, create := range []bool{true, false} {
		name := map[bool]string{true: "create", false: "delete"}[create]
		t.Run(name, func(t *testing.T) {
			factory := nfs_mocks.NewFactoryMock()
			scheduler := &task_mocks.SchedulerMock{}
			s := &service{
				factory:   factory,
				scheduler: scheduler,
				config:    &config.FilesystemConfig{},
			}
			factory.On("HasZone", "no-nfs").Return(false).Once()
			id := &disk_manager.FilesystemId{
				ZoneId:       "no-nfs",
				FilesystemId: "fs",
			}
			var err error
			if create {
				_, err = s.CreateFilesystem(
					ctx,
					&disk_manager.CreateFilesystemRequest{FilesystemId: id},
				)
			} else {
				_, err = s.DeleteFilesystem(
					ctx,
					&disk_manager.DeleteFilesystemRequest{FilesystemId: id},
				)
			}

			require.Error(t, err)
			require.True(t, task_errors.IsPublic(err))
			require.True(t, task_errors.IsSilent(err))
			status := grpc_status.Convert(err)
			require.Equal(t, grpc_codes.InvalidArgument, status.Code())
			require.Len(t, status.Details(), 1)
			detail, ok := status.Details()[0].(*disk_manager.ErrorDetails)
			require.True(t, ok)
			require.False(t, detail.Internal)
			scheduler.AssertNotCalled(
				t,
				"ScheduleTask",
				mock.Anything,
				mock.Anything,
				mock.Anything,
				mock.Anything,
			)
			scheduler.AssertNotCalled(
				t,
				"ScheduleNonCancellableTask",
				mock.Anything,
				mock.Anything,
				mock.Anything,
				mock.Anything,
				mock.Anything,
			)
			factory.AssertExpectations(t)
		})
	}
}

func TestDeleteFilesystemZoneExceptions(t *testing.T) {
	for _, zone := range []string{"", "disabled"} {
		t.Run("zone="+zone, func(t *testing.T) {
			factory := nfs_mocks.NewFactoryMock()
			scheduler := &task_mocks.SchedulerMock{}
			scheduler.On(
				"ScheduleNonCancellableTask",
				mock.Anything,
				"filesystem.DeleteFilesystem",
				"",
				"",
				mock.Anything,
			).Return("task", nil).Once()
			s := &service{
				factory:       factory,
				scheduler:     scheduler,
				disabledZones: common.NewDisabledZones([]string{"disabled"}),
			}
			id, err := s.DeleteFilesystem(
				context.Background(),
				&disk_manager.DeleteFilesystemRequest{
					FilesystemId: &disk_manager.FilesystemId{
						ZoneId:       zone,
						FilesystemId: "fs",
					},
				},
			)

			require.NoError(t, err)
			require.Equal(t, "task", id)
			factory.AssertNotCalled(t, "HasZone", mock.Anything)
			scheduler.AssertExpectations(t)
		})
	}
}

func TestFilesystemServiceConfiguredZone(t *testing.T) {
	ctx := context.Background()
	for _, create := range []bool{true, false} {
		name := map[bool]string{true: "create", false: "delete"}[create]
		t.Run(name, func(t *testing.T) {
			factory := nfs_mocks.NewFactoryMock()
			scheduler := &task_mocks.SchedulerMock{}
			s := &service{
				factory:   factory,
				scheduler: scheduler,
				config:    &config.FilesystemConfig{},
			}
			factory.On("HasZone", "zone").Return(true).Once()
			fsID := &disk_manager.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "fs",
			}
			var id string
			var err error
			if create {
				scheduler.On(
					"ScheduleTask",
					ctx,
					"filesystem.CreateFilesystem",
					"",
					mock.Anything,
				).Return("task", nil).Once()
				id, err = s.CreateFilesystem(
					ctx,
					&disk_manager.CreateFilesystemRequest{FilesystemId: fsID},
				)
			} else {
				scheduler.On(
					"ScheduleNonCancellableTask",
					ctx,
					"filesystem.DeleteFilesystem",
					"",
					"",
					mock.Anything,
				).Return("task", nil).Once()
				id, err = s.DeleteFilesystem(
					ctx,
					&disk_manager.DeleteFilesystemRequest{FilesystemId: fsID},
				)
			}

			require.NoError(t, err)
			require.Equal(t, "task", id)
			factory.AssertExpectations(t)
			scheduler.AssertExpectations(t)
		})
	}
}
