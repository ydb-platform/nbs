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
	"github.com/ydb-platform/nbs/cloud/tasks"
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
	// Prefix each of "request-0", "snapshot", "zone", "disk" with its
	// byte length as a big-endian uint64, then hash the concatenation.
	// The first 8 SHA-256 bytes give 15_634_230_551_587_504_460 as a
	// big-endian uint64. Take its remainder modulo 5 minutes in nanoseconds.
	const expectedOffset = 251_587_504_460 * time.Nanosecond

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
			ctx := headers.SetIncomingIdempotencyKey(context.Background(), "request-0")
			scheduler := tasks_mocks.NewSchedulerMock()

			before := time.Now()
			scheduler.On(
				"ScheduleTaskAt",
				ctx,
				"snapshots.CreateSnapshotFromDisk",
				"",
				mock.MatchedBy(func(timing tasks.TaskScheduleTiming) bool {
					return !timing.ReceivedAt.Before(before) &&
						!timing.ReceivedAt.After(time.Now()) &&
						timing.NotBefore.Sub(timing.ReceivedAt) == expectedOffset
				}),
				mock.MatchedBy(func(request *protos.CreateSnapshotFromDiskRequest) bool {
					return request.Durability == testCase.expectedDurability
				}),
			).Return("snapshot-task", nil).Once()

			service, err := NewService(scheduler, &config.SnapshotsConfig{})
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

	svc, err := NewService(nil, &config.SnapshotsConfig{
		CreateSnapshotStaggeringWindow: proto.String("30s"),
	})
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, svc.(*service).createSnapshotStaggeringWindow)
}

func TestSnapshotStartOffset(t *testing.T) {
	const (
		window       = 5 * time.Minute
		requestCount = 10_000
	)
	require.NotEqual(t,
		snapshotStartOffset("ab", "c", "zone", "disk", window),
		snapshotStartOffset("a", "bc", "zone", "disk", window),
	)

	// Repeat the SHA-256 calculation in TestCreateSnapshotPassesDurability
	// for keys "request-0" through "request-9999", keeping the other IDs
	// fixed. Group the resulting offsets by whole minutes since receipt.
	const (
		expectedMinute0 = 1990
		expectedMinute1 = 1962
		expectedMinute2 = 1984
		expectedMinute3 = 2038
		expectedMinute4 = 2026
	)
	expectedCounts := [...]int{
		expectedMinute0, expectedMinute1, expectedMinute2, expectedMinute3, expectedMinute4,
	}
	var counts [window / time.Minute]int
	for i := 0; i < requestCount; i++ {
		key := fmt.Sprintf("request-%d", i)
		offset := snapshotStartOffset(key, "snapshot", "zone", "disk", window)
		require.GreaterOrEqual(t, offset, time.Duration(0))
		require.Less(t, offset, window)
		counts[offset/time.Minute]++
	}
	require.Equal(t, expectedCounts, counts)
}
