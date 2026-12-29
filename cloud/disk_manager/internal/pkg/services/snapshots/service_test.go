package snapshots

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client/codes"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

func TestCreateSnapshotUseProxyOverlayDiskZoneBlacklist(t *testing.T) {
	testCases := []struct {
		name                          string
		useProxyOverlayDisk           *bool
		proxyOverlayDiskZoneBlacklist []string
		requestZone                   string
		expectedUseProxyOverlayDisk   bool
	}{
		{
			name:        "disabled by default",
			requestZone: "zone-a",
		},
		{
			name:                          "globally disabled",
			useProxyOverlayDisk:           proto.Bool(false),
			proxyOverlayDiskZoneBlacklist: []string{"zone-b"},
			requestZone:                   "zone-a",
		},
		{
			name:                        "empty blacklist preserves global flag",
			useProxyOverlayDisk:         proto.Bool(true),
			requestZone:                 "zone-a",
			expectedUseProxyOverlayDisk: true,
		},
		{
			name:                          "request zone blacklisted",
			useProxyOverlayDisk:           proto.Bool(true),
			proxyOverlayDiskZoneBlacklist: []string{"zone-a"},
			requestZone:                   "zone-a",
		},
		{
			name:                          "cell entry does not match parent zone",
			useProxyOverlayDisk:           proto.Bool(true),
			proxyOverlayDiskZoneBlacklist: []string{"zone-a-shard1"},
			requestZone:                   "zone-a",
			expectedUseProxyOverlayDisk:   true,
		},
		{
			name:                          "another zone blacklisted",
			useProxyOverlayDisk:           proto.Bool(true),
			proxyOverlayDiskZoneBlacklist: []string{"zone-b"},
			requestZone:                   "zone-a",
			expectedUseProxyOverlayDisk:   true,
		},
		{
			name:                          "zone matching is exact",
			useProxyOverlayDisk:           proto.Bool(true),
			proxyOverlayDiskZoneBlacklist: []string{"zone-a"},
			requestZone:                   "zone-a-other",
			expectedUseProxyOverlayDisk:   true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			scheduler := tasks_mocks.NewSchedulerMock()

			expectedRequest := &protos.CreateSnapshotFromDiskRequest{
				SrcDisk: &types.Disk{
					ZoneId: testCase.requestZone,
					DiskId: "disk",
				},
				DstSnapshotId:                    "snapshot",
				FolderId:                         "folder",
				UseS3:                            true,
				UseProxyOverlayDisk:              testCase.expectedUseProxyOverlayDisk,
				RetryBrokenDRBasedDiskCheckpoint: true,
			}
			scheduler.On(
				"ScheduleTask",
				ctx,
				"snapshots.CreateSnapshotFromDisk",
				"",
				mock.MatchedBy(func(request *protos.CreateSnapshotFromDiskRequest) bool {
					return proto.Equal(expectedRequest, request)
				}),
			).Return("snapshot-task", nil).Once()

			service, err := NewService(scheduler, &config.SnapshotsConfig{
				CreateSnapshotStaggeringWindow:   proto.String("0s"),
				UseProxyOverlayDisk:              testCase.useProxyOverlayDisk,
				UseProxyOverlayDiskZoneBlacklist: testCase.proxyOverlayDiskZoneBlacklist,
				UseS3ForFolder:                   []string{"folder"},
				RetryBrokenDRBasedDiskCheckpoint: proto.Bool(true),
			})
			require.NoError(t, err)
			taskID, err := service.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
				Src: &api.DiskId{
					ZoneId: testCase.requestZone,
					DiskId: "disk",
				},
				SnapshotId: "snapshot",
				FolderId:   "folder",
			})
			require.NoError(t, err)
			require.Equal(t, "snapshot-task", taskID)
			scheduler.AssertExpectations(t)
		})
	}
}

func TestCreateSnapshotPassesDurability(t *testing.T) {
	testCases := []struct {
		durability         api.SnapshotDurability
		expectedDurability types.SnapshotDurability
	}{
		{
			durability:         api.SnapshotDurability_SNAPSHOT_DURABILITY_DEFAULT,
			expectedDurability: types.SnapshotDurability_SNAPSHOT_DURABILITY_DEFAULT,
		},
		{
			durability:         api.SnapshotDurability_SNAPSHOT_DURABILITY_STANDARD,
			expectedDurability: types.SnapshotDurability_SNAPSHOT_DURABILITY_STANDARD,
		},
		{
			durability:         api.SnapshotDurability_SNAPSHOT_DURABILITY_HIGH,
			expectedDurability: types.SnapshotDurability_SNAPSHOT_DURABILITY_HIGH,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.durability.String(), func(t *testing.T) {
			ctx := context.Background()
			scheduler := tasks_mocks.NewSchedulerMock()

			scheduler.On(
				"ScheduleTaskAt",
				ctx,
				"snapshots.CreateSnapshotFromDisk",
				"",
				mock.Anything,
				mock.MatchedBy(func(request *protos.CreateSnapshotFromDiskRequest) bool {
					return request.Durability == testCase.expectedDurability
				}),
			).Return("snapshot-task", nil).Once()

			service, err := NewService(scheduler, &config.SnapshotsConfig{
				CreateSnapshotStaggeringWindow: proto.String("5m"),
			})
			require.NoError(t, err)
			_, err = service.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
				Src: &api.DiskId{
					ZoneId: "zone",
					DiskId: "disk",
				},
				SnapshotId: "snapshot",
				FolderId:   "folder",
				Durability: testCase.durability,
			})
			require.NoError(t, err)
			scheduler.AssertExpectations(t)
		})
	}
}

func TestCreateSnapshotRejectsMissingSrc(t *testing.T) {
	for _, window := range []string{"0s", "5m"} {
		t.Run(window, func(t *testing.T) {
			ctx := headers.SetIncomingIdempotencyKey(context.Background(), "request")
			scheduler := tasks_mocks.NewSchedulerMock()
			service, err := NewService(scheduler, &config.SnapshotsConfig{
				CreateSnapshotStaggeringWindow: proto.String(window),
			})
			require.NoError(t, err)

			id, err := service.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
				SnapshotId: "snapshot",
				FolderId:   "folder",
			})
			require.Empty(t, id)
			var detailed *errors.DetailedError
			require.ErrorAs(t, err, &detailed)
			require.Equal(t, int64(codes.InvalidArgument), detailed.Details.Code)
			require.Empty(t, scheduler.Calls)
		})
	}
}

func TestCreateSnapshotRejectsUnknownDurability(t *testing.T) {
	ctx := context.Background()
	scheduler := tasks_mocks.NewSchedulerMock()

	service, err := NewService(scheduler, &config.SnapshotsConfig{})
	require.NoError(t, err)
	_, err = service.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
		Src: &api.DiskId{
			ZoneId: "zone",
			DiskId: "disk",
		},
		SnapshotId: "snapshot",
		FolderId:   "folder",
		Durability: api.SnapshotDurability(100),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown snapshot durability")
	// Nothing is scheduled.
	require.Empty(t, scheduler.Calls)
}

func TestCreateSnapshotStaggeringWindow(t *testing.T) {
	for _, value := range []string{"-1s", "abc", ""} {
		_, err := NewService(nil, &config.SnapshotsConfig{
			CreateSnapshotStaggeringWindow: proto.String(value),
		})
		require.ErrorContains(t, err, "CreateSnapshotStaggeringWindow")
		require.ErrorContains(t, err, fmt.Sprintf("%q", value))
	}

	// Prefix each of "request-0", "snapshot", "zone", "disk" with its
	// byte length as a big-endian uint64. The first eight bytes of the
	// SHA-256 digest are 15_634_230_551_587_504_460 (big-endian).
	// These are its remainders modulo the respective windows in ns.
	const (
		fiveMinuteOffset   = 251_587_504_460 * time.Nanosecond
		thirtySecondOffset = 11_587_504_460 * time.Nanosecond
		taskType           = "snapshots.CreateSnapshotFromDisk"
	)

	for _, tc := range []struct {
		name   string
		cfg    *config.SnapshotsConfig
		offset time.Duration
	}{
		{"missing section", nil, 0},
		{"missing field", &config.SnapshotsConfig{}, 0},
		{"5m", &config.SnapshotsConfig{CreateSnapshotStaggeringWindow: proto.String("5m")}, fiveMinuteOffset},
		{"30s", &config.SnapshotsConfig{CreateSnapshotStaggeringWindow: proto.String("30s")}, thirtySecondOffset},
		{"disabled", &config.SnapshotsConfig{CreateSnapshotStaggeringWindow: proto.String("0s")}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := headers.SetIncomingIdempotencyKey(context.Background(), "request-0")
			scheduler := tasks_mocks.NewSchedulerMock()
			svc, err := NewService(scheduler, tc.cfg)
			require.NoError(t, err)

			expected := &protos.CreateSnapshotFromDiskRequest{
				SrcDisk:       &types.Disk{ZoneId: "zone", DiskId: "disk"},
				DstSnapshotId: "snapshot",
				FolderId:      "folder",
			}
			request := mock.MatchedBy(func(req *protos.CreateSnapshotFromDiskRequest) bool {
				return proto.Equal(expected, req)
			})
			var timing tasks.TaskScheduleTiming
			if tc.offset == 0 {
				scheduler.On("ScheduleTask", ctx, taskType, "", request).Return("task", nil).Once()
			} else {
				scheduler.On("ScheduleTaskAt", ctx, taskType, "", mock.Anything, request).
					Run(func(args mock.Arguments) { timing = args.Get(3).(tasks.TaskScheduleTiming) }).
					Return("task", nil).Once()
			}

			before := time.Now()
			id, err := svc.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
				Src:        &api.DiskId{ZoneId: "zone", DiskId: "disk"},
				SnapshotId: "snapshot",
				FolderId:   "folder",
			})
			after := time.Now()
			require.NoError(t, err)
			require.Equal(t, "task", id)
			scheduler.AssertExpectations(t)
			if tc.offset != 0 {
				require.WithinRange(t, timing.ReceivedAt, before, after)
				require.Equal(t, tc.offset, timing.NotBefore.Sub(timing.ReceivedAt))
			}
		})
	}
}

func TestSnapshotStartOffset(t *testing.T) {
	const window = 5 * time.Minute
	// The two pairs would collide if the strings were simply concatenated.
	first := snapshotStartOffset("ab", "c", "zone", "disk", window)
	second := snapshotStartOffset("a", "bc", "zone", "disk", window)
	require.NotEqual(t, first, second)
	require.Equal(t, first, snapshotStartOffset("ab", "c", "zone", "disk", window))
	for _, offset := range []time.Duration{first, second} {
		require.GreaterOrEqual(t, offset, time.Duration(0))
		require.Less(t, offset, window)
	}
	// The only possible remainder modulo one nanosecond is zero.
	require.Zero(t, snapshotStartOffset("ab", "c", "zone", "disk", time.Nanosecond))
}
