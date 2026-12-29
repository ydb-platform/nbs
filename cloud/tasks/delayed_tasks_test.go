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
	promoteDelayedTasks(ctx, storage, config)
	storage.AssertExpectations(t)
	require.WithinRange(t, firstPoll, startedAt, secondPoll)
	require.WithinRange(t, secondPoll, firstPoll.Add(config.periodMin), time.Now())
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
		promoteDelayedTasks(ctx, storage, config)
	}()
	select {
	case <-done:
		storage.AssertExpectations(t)
	case <-time.After(5 * time.Second):
		t.Fatal("promotion worker did not stop on cancellation")
	}
}
