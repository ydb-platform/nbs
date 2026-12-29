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
	taskStorage.On("ListTasksWithStatus", ctx, mock.Anything).Return(nil, nil).Times(3 * 4)
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).Return(stats, nil).Once()
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).
		Return(storage.DelayedTaskStats{}, errors.New("read failed")).Once()
	taskStorage.On("GetDelayedTaskStats", ctx, mock.Anything).
		Return(storage.DelayedTaskStats{}, nil).Once()
	taskStorage.On("ListHangingTasks", ctx, ^uint64(0)).Return(nil, nil).Twice()
	stop := errors.New("stop collector")
	taskStorage.On("ListHangingTasks", ctx, ^uint64(0)).Return(nil, stop).Once()

	var validity []float64
	registry.GetGauge("delayedTaskStatsValid", nil).On("Set", mock.Anything).
		Run(func(args mock.Arguments) { validity = append(validity, args.Get(0).(float64)) })
	for name, value := range map[string]float64{
		"delayedTasks":                 4,
		"delayedTasksDue":              3,
		"delayedTaskMaxOverdueSeconds": 5,
		"delayedTaskAvgOverdueSeconds": 2,
	} {
		gauge := registry.GetGauge(name, nil)
		gauge.On("Set", value).Once()
		gauge.On("Set", 0.0).Once()
	}
	require.ErrorIs(t, collector.Run(ctx, nil), stop)
	// Startup, successful poll, failed poll, successful poll, cleanup.
	require.Equal(t, []float64{0, 0, 1, 0, 0, 1, 0}, validity)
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
