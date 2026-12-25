package filesystem

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	nfs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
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
			factory.On("IsZoneSupported", "no-nfs").Return(false).Once()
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

func requireInvalidArgument(t *testing.T, err error) {
	require.Error(t, err)
	detailedError := &task_errors.DetailedError{}
	require.True(t, errors.As(err, &detailedError))
	require.Equal(t, int64(codes.InvalidArgument), detailedError.Details.Code)
}

func TestCreateFilesystemWithFastShards(t *testing.T) {
	ctx := context.Background()
	factory := nfs_mocks.NewFactoryMock()
	scheduler := &task_mocks.SchedulerMock{}
	s := &service{
		factory:   factory,
		scheduler: scheduler,
		config:    &config.FilesystemConfig{},
	}
	factory.On("HasZone", "zone").Return(true)

	newRequest := func() *disk_manager.CreateFilesystemRequest {
		return &disk_manager.CreateFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone",
				FilesystemId: "fs",
			},
			BlockSize:     4096,
			Size:          4096 * 1024,
			FastshardKind: disk_manager.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONREPL,
		}
	}

	scheduler.On(
		"ScheduleTask",
		ctx,
		"filesystem.CreateFilesystem",
		"",
		mock.MatchedBy(func(params *protos.CreateFilesystemRequest) bool {
			return params.FastshardKind ==
				types.FilesystemFastshardKind_FILESYSTEM_FASTSHARD_KIND_NONREPL
		}),
	).Return("task", nil).Once()

	taskID, err := s.CreateFilesystem(ctx, newRequest())
	require.NoError(t, err)
	require.Equal(t, "task", taskID)

	// Fast shards are not supported for external filesystems.
	req := newRequest()
	req.IsExternal = true
	_, err = s.CreateFilesystem(ctx, req)
	requireInvalidArgument(t, err)

	// Fast shards are not supported for creation from snapshot.
	req = newRequest()
	req.Src = &disk_manager.CreateFilesystemRequest_SrcSnapshotId{
		SrcSnapshotId: "snapshot",
	}
	_, err = s.CreateFilesystem(ctx, req)
	requireInvalidArgument(t, err)

	// Unknown kinds are rejected.
	req = newRequest()
	req.FastshardKind = 100
	_, err = s.CreateFilesystem(ctx, req)
	requireInvalidArgument(t, err)

	mock.AssertExpectationsForObjects(t, scheduler)
}

func TestDeleteFilesystemZoneExceptions(t *testing.T) {
	for _, zone := range []string{""} {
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
				factory:   factory,
				scheduler: scheduler,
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
			factory.AssertNotCalled(t, "IsZoneSupported", mock.Anything)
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
			factory.On("IsZoneSupported", "zone").Return(true).Once()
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

func TestDeleteFilesystemInUnsupportedZone(t *testing.T) {
	ctx := context.Background()
	factory := nfs.NewFactory(
		ctx,
		&nfs_config.ClientConfig{SupportedZones: []string{"zone-a"}},
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil,
	)
	scheduler := &task_mocks.SchedulerMock{}
	s := &service{factory: factory, scheduler: scheduler}

	taskID, err := s.DeleteFilesystem(
		ctx,
		&disk_manager.DeleteFilesystemRequest{
			FilesystemId: &disk_manager.FilesystemId{
				ZoneId:       "zone-b",
				FilesystemId: "filesystem",
			},
		},
	)

	require.Empty(t, taskID)
	require.Error(t, err)
	require.True(t, task_errors.IsPublic(err))
	status := grpc_status.Convert(err)
	require.Equal(t, grpc_codes.InvalidArgument, status.Code())
	require.Len(t, status.Details(), 1)
	detail, ok := status.Details()[0].(*disk_manager.ErrorDetails)
	require.True(t, ok)
	require.False(t, detail.Internal)
	scheduler.AssertNotCalled(
		t,
		"ScheduleNonCancellableTask",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	)
}
