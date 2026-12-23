package collector

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

////////////////////////////////////////////////////////////////////////////////

func RegisterForExecution(
	ctx context.Context,
	config *server_config.DisabledZonesConfig,
	zonePolicy *zones.Policy,
	queue zones.DeletionQueue,
	taskRegistry *tasks.Registry,
	taskScheduler tasks.Scheduler,
	nbsFactory nbs.Factory,
	nfsFactory nfs.Factory,
	resourceStorage resources.Storage,
) error {

	scheduleInterval, err := time.ParseDuration(
		config.GetCollectDeletionQueueTaskScheduleInterval(),
	)
	if err != nil {
		return err
	}

	err = taskRegistry.RegisterForExecution(
		"zones.CollectDeletionQueue",
		func() tasks.Task {
			return &collectDeletionQueueTask{
				zonePolicy:      zonePolicy,
				queue:           queue,
				nbsFactory:      nbsFactory,
				nfsFactory:      nfsFactory,
				resourceStorage: resourceStorage,
				limit:           config.GetCollectDeletionQueueLimit(),
			}
		},
	)
	if err != nil {
		return err
	}

	taskScheduler.ScheduleRegularTasks(
		ctx,
		"zones.CollectDeletionQueue",
		tasks.TaskSchedule{
			ScheduleInterval: scheduleInterval,
			MaxTasksInflight: 1,
		},
	)
	return nil
}
