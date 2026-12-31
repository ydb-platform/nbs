package tasks

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	metrics_mocks "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/storage/mocks"
)

// A non-default limit makes it visible if the worker ignores the configuration.
const testPromotionLimit uint64 = 7

func TestDelayedTasksPromotionConfig(t *testing.T) {
	for _, tc := range []struct {
		config *tasks_config.TasksConfig
		field  string
	}{
		{&tasks_config.TasksConfig{DelayedTasksPromotionWorkersCount: proto.Uint64(0)}, "WorkersCount"},
		{&tasks_config.TasksConfig{DelayedTasksPromotionLimit: proto.Uint64(0)}, "Limit"},
		{&tasks_config.TasksConfig{DelayedTasksPromotionPeriodMin: proto.String("abc")}, "PeriodMin"},
		{&tasks_config.TasksConfig{DelayedTasksPromotionPeriodMin: proto.String("0s")}, "PeriodMin"},
		{&tasks_config.TasksConfig{DelayedTasksPromotionPeriodMax: proto.String("-1s")}, "PeriodMax"},
		{&tasks_config.TasksConfig{
			DelayedTasksPromotionPeriodMin: proto.String("2s"),
			DelayedTasksPromotionPeriodMax: proto.String("1s"),
		}, "PeriodMax"},
	} {
		err := StartRunners(newContext(), nil, nil, nil, tc.config, "")
		require.ErrorContains(t, err, "DelayedTasksPromotion"+tc.field)
	}
}

func TestDelayedTasksPromotionRetriesWithFreshTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(newContext(), 5*time.Second)
	defer cancel()
	config := delayedTasksPromotionConfig{
		limit:     testPromotionLimit,
		periodMin: time.Millisecond,
		periodMax: time.Millisecond,
	}

	storage := mocks.NewStorageMock()
	var firstPoll, secondPoll time.Time
	storage.On("PromoteDelayedTasks", ctx, mock.Anything, config.limit).
		Run(func(args mock.Arguments) {
			firstPoll = args.Get(1).(time.Time)
		}).Return(nil, errors.New("temporary storage error")).Once()
	storage.On("PromoteDelayedTasks", ctx, mock.Anything, config.limit).
		Run(func(args mock.Arguments) {
			secondPoll = args.Get(1).(time.Time)
			cancel()
		}).Return(nil, nil).Once()

	startedAt := time.Now()
	promoteDelayedTasks(ctx, storage, config, empty.NewRegistry())
	storage.AssertExpectations(t)
	require.WithinRange(t, firstPoll, startedAt, secondPoll)
	require.WithinRange(t, secondPoll, firstPoll.Add(config.periodMin), time.Now())
}

func TestDelayedTasksPromotionMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(newContext())
	defer cancel()
	config := delayedTasksPromotionConfig{limit: testPromotionLimit}
	taskStorage := mocks.NewStorageMock()
	registry := metrics_mocks.NewRegistryMock()
	// Only the first folder committed before the other failed.
	promotions := []storage.TaskPromotion{
		{TaskType: "snapshot", Delay: time.Second},
		{TaskType: "disk", Delay: time.Minute},
	}
	for _, promotion := range promotions {
		tags := map[string]string{"type": promotion.TaskType}
		registry.GetDurationHistogram("promotionDelay", tags, taskDelayBuckets).
			On("RecordDuration", promotion.Delay).Once()
	}
	taskStorage.On("PromoteDelayedTasks", ctx, mock.Anything, config.limit).
		Run(func(mock.Arguments) { cancel() }).
		Return(promotions, errors.New("second folder failed")).Once()
	promoteDelayedTasks(ctx, taskStorage, config, registry)
	taskStorage.AssertExpectations(t)
	registry.AssertAllExpectations(t)
}

func TestDelayedTaskMetricsRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(newContext(), 5*time.Second)
	defer cancel()
	registry := metrics_mocks.NewRegistryMock()
	taskStorage := mocks.NewStorageMock()
	collector := collectListerMetricsTask{
		storage:                   taskStorage,
		registry:                  registry,
		metricsCollectionInterval: time.Millisecond,
	}

	// Three polls: populated, failed, then empty. Stop after the last poll.
	stats := storage.DelayedTaskStats{
		Total: 4, Due: 3, TotalOverdueSeconds: 6, MaxOverdueSeconds: 5,
	}
	type gauges struct {
		total, due, maxAge, avgAge, valid float64
	}
	// Simulate a previous collector leaving a valid reading behind.
	current := gauges{valid: 1}
	for name, value := range map[string]*float64{
		"delayedTasks":                 &current.total,
		"delayedTasksDue":              &current.due,
		"delayedTaskMaxOverdueSeconds": &current.maxAge,
		"delayedTaskAvgOverdueSeconds": &current.avgAge,
		"delayedTaskStatsValid":        &current.valid,
	} {
		target := value
		registry.GetGauge(name, nil).On("Set", mock.Anything).
			Run(func(args mock.Arguments) { *target = args.Get(0).(float64) })
	}
	var readings []gauges
	taskStorage.On("ListTasksWithStatus", ctx, mock.Anything).Run(func(mock.Arguments) {
		if len(readings) == 0 {
			require.Zero(t, current.valid, "collector must clear validity at startup")
		}
	}).Return(nil, nil).Times(3 * 4)
	checkInvalid := func(mock.Arguments) {
		require.Zero(t, current.valid, "validity must be cleared before querying YDB")
	}
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).Run(checkInvalid).
		Return(stats, nil).Once()
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).Run(checkInvalid).
		Return(storage.DelayedTaskStats{}, errors.New("read failed")).Once()
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).Run(checkInvalid).
		Return(storage.DelayedTaskStats{}, nil).Once()

	// Observe the gauges at the end of each poll, before the next one
	// can overwrite a bad reading. An unsuccessful read only clears validity.
	record := func(mock.Arguments) { readings = append(readings, current) }
	taskStorage.On("ListHangingTasks", ctx, ^uint64(0)).Run(record).Return(nil, nil).Twice()
	stop := errors.New("stop collector")
	taskStorage.On("ListHangingTasks", ctx, ^uint64(0)).Run(record).Return(nil, stop).Once()

	require.ErrorIs(t, collector.Run(ctx, nil), stop)
	// Six seconds of overdue time divided among three due tasks.
	populated := gauges{total: 4, due: 3, maxAge: 5, avgAge: 2, valid: 1}
	failed := populated
	failed.valid = 0
	require.Equal(t, []gauges{populated, failed, {valid: 1}}, readings)
	require.Zero(t, current.valid)
	taskStorage.AssertExpectations(t)
	registry.AssertAllExpectations(t)
}

func TestDelayedTasksPromotionStopsOnCancellation(t *testing.T) {
	config, err := parseDelayedTasksPromotionConfig(&tasks_config.TasksConfig{
		DelayedTasksPromotionLimit:     proto.Uint64(testPromotionLimit),
		DelayedTasksPromotionPeriodMin: proto.String("1h"),
		DelayedTasksPromotionPeriodMax: proto.String("1h"),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()
	storage := mocks.NewStorageMock()
	storage.On("PromoteDelayedTasks", ctx, mock.Anything, testPromotionLimit).
		Run(func(mock.Arguments) { cancel() }).Return(nil, nil).Once()
	done := make(chan struct{})
	go func() {
		defer close(done)
		promoteDelayedTasks(ctx, storage, config, empty.NewRegistry())
	}()
	select {
	case <-done:
		storage.AssertExpectations(t)
	case <-time.After(5 * time.Second):
		t.Fatal("promotion worker did not stop on cancellation")
	}
}
