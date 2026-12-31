package tasks

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/ydb-platform/nbs/cloud/tasks/common"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

type delayedTasksPromotionConfig struct {
	workersCount uint64
	limit        uint64
	periodMin    time.Duration
	periodMax    time.Duration
}

func parseDelayedTasksPromotionConfig(
	config *tasks_config.TasksConfig,
) (delayedTasksPromotionConfig, error) {

	c := delayedTasksPromotionConfig{
		workersCount: config.GetDelayedTasksPromotionWorkersCount(),
		limit:        config.GetDelayedTasksPromotionLimit(),
	}
	if c.workersCount == 0 {
		return c, fmt.Errorf("DelayedTasksPromotionWorkersCount must be positive, got 0")
	}
	if c.limit == 0 {
		return c, fmt.Errorf("DelayedTasksPromotionLimit must be positive, got 0")
	}

	min := config.GetDelayedTasksPromotionPeriodMin()
	max := config.GetDelayedTasksPromotionPeriodMax()
	var err error
	c.periodMin, err = time.ParseDuration(min)
	if err != nil || c.periodMin <= 0 {
		return c, fmt.Errorf("DelayedTasksPromotionPeriodMin must be a positive duration, got %q", min)
	}
	c.periodMax, err = time.ParseDuration(max)
	if err != nil || c.periodMax <= 0 {
		return c, fmt.Errorf("DelayedTasksPromotionPeriodMax must be a positive duration, got %q", max)
	}
	if c.periodMin > c.periodMax {
		return c, fmt.Errorf(
			"DelayedTasksPromotionPeriodMin %q exceeds DelayedTasksPromotionPeriodMax %q",
			min,
			max,
		)
	}

	return c, nil
}

func startDelayedTasksPromotion(
	ctx context.Context,
	taskStorage storage.Storage,
	config delayedTasksPromotionConfig,
	registry metrics.Registry,
) {

	for i := uint64(0); i < config.workersCount; i++ {
		go promoteDelayedTasks(ctx, taskStorage, config, registry)
	}
}

func promoteDelayedTasks(
	ctx context.Context,
	taskStorage storage.Storage,
	config delayedTasksPromotionConfig,
	registry metrics.Registry,
) {

	for ctx.Err() == nil {
		promotions, err := taskStorage.PromoteDelayedTasks(ctx, time.Now(), config.limit)
		// One folder may have committed even if the other failed.
		for _, promotion := range promotions {
			registry.WithTags(map[string]string{"type": promotion.TaskType}).
				DurationHistogram("promotionDelay", taskDelayBuckets).
				RecordDuration(promotion.Delay)
		}
		if len(promotions) != 0 {
			logging.Debug(ctx, "Promoted %v delayed tasks", len(promotions))
		}

		pause := common.RandomDuration(config.periodMin, config.periodMax)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logging.Warn(ctx, "Failed to promote delayed tasks: %v", err)
			// Back off beyond the normal polling interval, retaining jitter.
			if pause <= math.MaxInt64-config.periodMax {
				pause += config.periodMax
			} else {
				pause = math.MaxInt64
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}
