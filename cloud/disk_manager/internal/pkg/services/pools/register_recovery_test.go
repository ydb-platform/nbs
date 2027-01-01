package pools

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	pools_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/config"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

type recoveryScheduler struct {
	tasks.Scheduler
	scheduled map[string]bool
}

func (s *recoveryScheduler) ScheduleRegularTasks(
	_ context.Context,
	name string,
	_ tasks.TaskSchedule,
) {

	s.scheduled[name] = true
}

////////////////////////////////////////////////////////////////////////////////

func TestRecoveryRegularPoolTasks(t *testing.T) {
	for restored := 0; restored < 4; restored++ {
		for _, optimize := range []bool{false, true} {
			name := fmt.Sprintf("stages=%d/optimize=%t", restored, optimize)
			t.Run(name, func(t *testing.T) {
				s := &recoveryScheduler{scheduled: map[string]bool{}}
				registry := tasks.NewRegistry()
				err := RegisterForExecution(
					context.Background(),
					&pools_config.PoolsConfig{
						RegularBaseDiskOptimizationEnabled: proto.Bool(
							optimize,
						),
					},
					registry,
					s,
					nil,
					nil,
					nil, // disabled zones
					nil, // resource storage
					&server_config.RecoveryConfig{
						ImagesAndSnapshotsMetadataRestored: proto.Bool(
							restored&1 != 0,
						),
						DisksAndSlotsMetadataRestored: proto.Bool(
							restored&2 != 0,
						),
					},
				)
				require.NoError(t, err)
				require.Equal(
					t,
					restored == 3,
					s.scheduled["pools.ScheduleBaseDisks"],
				)
				require.Equal(
					t,
					restored == 3 && optimize,
					s.scheduled["pools.OptimizeBaseDisks"],
				)
				require.Equal(
					t,
					restored&2 != 0,
					s.scheduled["pools.DeleteBaseDisks"],
				)
				require.True(t, s.scheduled["pools.ClearDeletedBaseDisks"])
				require.True(t, s.scheduled["pools.ClearReleasedSlots"])
				require.Contains(t, registry.TaskTypes(), "pools.ConfigurePool")
				require.Contains(
					t,
					registry.TaskTypes(),
					"pools.ScheduleBaseDisks",
				)
			})
		}
	}

	s := &recoveryScheduler{scheduled: map[string]bool{}}
	require.NoError(t, RegisterForExecution(
		context.Background(),
		&pools_config.PoolsConfig{},
		tasks.NewRegistry(),
		s,
		nil,
		nil,
		nil, // Disabled zones.
		nil,
		nil, // Recovery config.
	))
	require.Len(t, s.scheduled, 5)
}
