package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
)

func TestReadyToRunStatus(t *testing.T) {
	now := time.Now()
	state := TaskState{}
	require.Equal(t, TaskStatusReadyToRun, readyToRunStatus(&state, now))
	state.AvailableAt = now
	require.Equal(t, TaskStatusReadyToRun, readyToRunStatus(&state, now))
	state.AvailableAt = now.Add(time.Second)
	require.Equal(t, TaskStatusReadyToRunDelayed, readyToRunStatus(&state, now))
	state.FirstRunStartedAt = now
	require.Equal(t, TaskStatusReadyToRun, readyToRunStatus(&state, now))
}

func TestStorageYDBDelayedTasks(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	receivedAt := now.Add(-time.Millisecond)
	due := now.Add(time.Hour)
	task := TaskState{
		IdempotencyKey: getIdempotencyKeyForTest(t),
		TaskType:       "snapshot",
		ReceivedAt:     receivedAt,
		AvailableAt:    due,
		CreatedAt:      now,
		ModifiedAt:     now,
		Status:         TaskStatusReadyToRun,
	}
	id, err := s.CreateTask(ctx, task)
	require.NoError(t, err)

	// Reopen storage and retry the request after disabling staggering.
	s, err = NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)
	retry := task
	retry.ReceivedAt = time.Time{}
	retry.AvailableAt = time.Time{}
	retry.CreatedAt = now.Add(time.Minute)
	retry.ModifiedAt = retry.CreatedAt
	repeatedID, err := s.CreateTask(ctx, retry)
	require.NoError(t, err)
	require.Equal(t, id, repeatedID)
	state, err := s.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRunDelayed, state.Status)
	require.True(t, state.CreatedAt.Equal(now))
	require.True(t, state.ReceivedAt.Equal(receivedAt))
	require.True(t, state.AvailableAt.Equal(due))
	require.Zero(t, state.FirstRunStartedAt)
	require.Zero(t, state.CancelRequestedAt)

	_, err = s.LockTaskToRun(ctx, TaskInfo{ID: id}, due, "host", "runner")
	require.Error(t, err)
	batch, err := s.PromoteDelayedTasks(ctx, due.Add(-time.Microsecond), 10)
	require.NoError(t, err)
	require.Empty(t, batch)
	ready, err := s.ListTasksReadyToRun(ctx, 10, nil)
	require.NoError(t, err)
	require.Empty(t, ready)

	task.IdempotencyKey = getIdempotencyKeyForTest(t)
	task.AvailableAt = due.Add(time.Second)
	laterID, err := s.CreateTask(ctx, task)
	require.NoError(t, err)
	batch, err = s.PromoteDelayedTasks(ctx, due, 10)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, task.TaskType, batch[0].TaskType)
	ready, err = s.ListTasksReadyToRun(ctx, 10, nil)
	require.NoError(t, err)
	require.Equal(t, []TaskInfo{{ID: id, TaskType: task.TaskType, GenerationID: 1}}, ready)
	state, err = s.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)
	require.True(t, state.ModifiedAt.Equal(due))
	require.True(t, state.ChangedStateAt.Equal(due))
	require.True(t, state.AvailableAt.Equal(due))
	require.Zero(t, state.FirstRunStartedAt)

	locked, err := s.LockTaskToRun(ctx, ready[0], due, "host", "runner")
	require.NoError(t, err)
	require.True(t, locked.FirstRun)
	require.True(t, locked.FirstRunStartedAt.Equal(due))

	// A replacement runner after a crash must not report another first run.
	s, err = NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)
	info := TaskInfo{ID: id, GenerationID: locked.GenerationID}
	locked, err = s.LockTaskToRun(ctx, info, due.Add(time.Minute), "host", "other")
	require.NoError(t, err)
	require.False(t, locked.FirstRun)
	require.True(t, locked.FirstRunStartedAt.Equal(due))
	batch, err = s.PromoteDelayedTasks(ctx, task.AvailableAt, 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	state, err = s.GetTask(ctx, laterID)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)

	task.IdempotencyKey = getIdempotencyKeyForTest(t)
	task.AvailableAt = now
	immediateID, err := s.CreateTask(ctx, task)
	require.NoError(t, err)
	state, err = s.GetTask(ctx, immediateID)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)
	require.True(t, state.AvailableAt.Equal(now))
}

func TestStorageYDBDelayedTaskTransitions(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	due := now.Add(time.Hour)
	create := func(dependencies ...string) string {
		id, err := s.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			CreatedAt:      now,
			ModifiedAt:     now,
			AvailableAt:    due,
			Dependencies:   common.NewStringSet(dependencies...),
		})
		require.NoError(t, err)
		return id
	}
	checkQueue := func(ids ...string) {
		t.Helper()
		res, err := db.ExecuteRO(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			select id from ready_to_run_delayed
		`, db.AbsolutePath(config.GetStorageFolder())))
		require.NoError(t, err)
		defer res.Close()
		actual, err := scanTaskIDsStream(ctx, res)
		require.NoError(t, err)
		require.ElementsMatch(t, ids, actual)
	}

	dependency := create()
	id := create(dependency)
	other := create()
	checkQueue(dependency, other)
	state, err := s.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, TaskStatusWaitingToRun, state.Status)
	require.NoError(t, s.ForceFinishTask(ctx, dependency))
	checkQueue(id, other)
	require.NoError(t, s.PauseTask(ctx, id))
	checkQueue(other)
	require.NoError(t, s.ResumeTask(ctx, id))
	checkQueue(id, other)
	require.NoError(t, s.PauseTask(ctx, other))

	cancelAt := time.Now().UTC().Truncate(time.Microsecond).Add(time.Second)
	for _, taskID := range []string{id, other} {
		for _, at := range []time.Time{cancelAt, cancelAt.Add(time.Minute)} {
			_, err := s.MarkForCancellation(ctx, taskID, at)
			require.NoError(t, err)
		}
		state, err := s.GetTask(ctx, taskID)
		require.NoError(t, err)
		require.Equal(t, TaskStatusReadyToCancel, state.Status)
		require.True(t, state.CancelRequestedAt.Equal(cancelAt))
		require.GreaterOrEqual(t, state.WaitingDuration, time.Duration(0))
	}
	checkQueue()
	cancelling, err := s.ListTasksReadyToCancel(ctx, 10, nil)
	require.NoError(t, err)
	require.Len(t, cancelling, 2)
	locked, err := s.LockTaskToCancel(ctx, cancelling[0], cancelAt.Add(time.Minute), "host", "runner")
	require.NoError(t, err)
	require.False(t, locked.FirstRun)
	require.Zero(t, locked.FirstRunStartedAt)
	require.True(t, locked.CancelRequestedAt.Equal(cancelAt))
	batch, err := s.PromoteDelayedTasks(ctx, due, 10)
	require.NoError(t, err)
	require.Empty(t, batch)
}

func TestStorageYDBDelayedTaskStats(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	legacy := "storage_ydb_test/" + t.Name() + "_legacy"
	require.NoError(t, CreateYDBTables(ctx, &tasks_config.TasksConfig{StorageFolder: &legacy}, db, false))
	config := &tasks_config.TasksConfig{LegacyStorageFolder: &legacy}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	due := now.Add(time.Hour)
	check := func(at time.Time, expected DelayedTaskStats) {
		t.Helper()
		stats, err := s.GetDelayedTaskStats(ctx, at)
		require.NoError(t, err)
		require.Equal(t, expected, stats)
	}
	create := func(folder string, at time.Time) string {
		t.Helper()
		id, err := s.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			StorageFolder:  folder,
			ZoneID:         "another-zone",
			CreatedAt:      now,
			ModifiedAt:     now,
			AvailableAt:    at,
		})
		require.NoError(t, err)
		return id
	}
	check(now, DelayedTaskStats{})
	create(legacy, due.Add(-2*time.Second))
	create(config.GetStorageFolder(), due.Add(-500*time.Millisecond))
	create(config.GetStorageFolder(), due)
	future := create(legacy, due.Add(time.Second))
	check(now, DelayedTaskStats{Total: 4})
	check(due, DelayedTaskStats{Total: 4, Due: 3, TotalOverdueSeconds: 2.5, MaxOverdueSeconds: 2})

	_, err = s.PromoteDelayedTasks(ctx, due, 2)
	require.NoError(t, err)
	check(due, DelayedTaskStats{Total: 1})
	_, err = s.MarkForCancellation(ctx, future, due)
	require.NoError(t, err)
	check(due, DelayedTaskStats{})
}

func TestStorageYDBDelayedTaskHanging(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	timeout := "1h"
	config := &tasks_config.TasksConfig{HangingTaskTimeout: &timeout}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	now := time.Now()
	old := now.Add(-2 * time.Hour)
	recent := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	create := func(createdAt, availableAt time.Time) string {
		t.Helper()
		id, err := s.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			CreatedAt:      createdAt,
			ModifiedAt:     createdAt,
			AvailableAt:    availableAt,
		})
		require.NoError(t, err)
		return id
	}
	create(old, future)
	create(old, recent)
	create(recent, old)
	overdue := create(old, old)
	cancel := func(id string, at time.Time) string {
		t.Helper()
		_, err := s.MarkForCancellation(ctx, id, at)
		require.NoError(t, err)
		return id
	}
	ordinary := cancel(create(old, time.Time{}), recent)
	cancel(create(old, old), recent)
	cancel(create(old, future), recent)
	earlyCancel := cancel(create(old, future), old)
	afterRun := create(old, old)
	_, err = s.LockTaskToRun(ctx, TaskInfo{ID: afterRun}, recent, "host", "runner")
	require.NoError(t, err)
	cancel(afterRun, now)

	hanging, err := s.ListHangingTasks(ctx, 100)
	require.NoError(t, err)
	var ids []string
	for _, task := range hanging {
		ids = append(ids, task.ID)
	}
	require.ElementsMatch(t, []string{overdue, ordinary, earlyCancel, afterRun}, ids)
}

func TestCompoundStoragePromoteDelayedTasks(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	legacy := "storage_ydb_test/" + t.Name() + "_legacy"
	legacyConfig := &tasks_config.TasksConfig{StorageFolder: &legacy}
	require.NoError(t, CreateYDBTables(ctx, legacyConfig, db, false))
	config := &tasks_config.TasksConfig{LegacyStorageFolder: &legacy}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	due := now.Add(time.Hour)
	for _, folder := range []string{legacy, config.GetStorageFolder()} {
		for i := 0; i < 2; i++ {
			_, err := s.CreateTask(ctx, TaskState{
				IdempotencyKey: getIdempotencyKeyForTest(t),
				TaskType:       folder,
				StorageFolder:  folder,
				CreatedAt:      now,
				ModifiedAt:     now,
				AvailableAt:    due,
			})
			require.NoError(t, err)
		}
	}
	batch, err := s.PromoteDelayedTasks(ctx, due, 1)
	require.NoError(t, err)
	require.Len(t, batch, 2)
	require.Equal(t, legacy, batch[0].TaskType)
	require.Equal(t, config.GetStorageFolder(), batch[1].TaskType)

	// The second folder fails after the first transaction has committed.
	require.NoError(t, db.DropTable(ctx, config.GetStorageFolder(), "ready_to_run_delayed"))
	_, err = s.GetDelayedTaskStats(ctx, due)
	require.Error(t, err)
	batch, err = s.PromoteDelayedTasks(ctx, due, 1)
	require.Error(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, legacy, batch[0].TaskType)
}

func TestStorageYDBConcurrentPromotion(t *testing.T) {
	// Leave one task for the second batch so both workers must contribute.
	const batchLimit = 2
	const taskCount = batchLimit + 1

	ctx, cancel := context.WithCancel(newContext())
	defer cancel()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	first, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)
	second, err := NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	due := now.Add(time.Hour)
	for i := 0; i < taskCount; i++ {
		_, err := first.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			CreatedAt:      now,
			ModifiedAt:     now,
			AvailableAt:    due,
		})
		require.NoError(t, err)
	}

	type result struct {
		batch []TaskPromotion
		err   error
	}
	storages := []Storage{first, second}
	results := make(chan result, len(storages))
	for _, s := range storages {
		go func(s Storage) {
			batch, err := s.PromoteDelayedTasks(ctx, due, batchLimit)
			results <- result{batch, err}
		}(s)
	}
	total := 0
	for range storages {
		r := <-results
		require.NoError(t, r.err)
		require.LessOrEqual(t, len(r.batch), batchLimit)
		total += len(r.batch)
	}
	require.Equal(t, taskCount, total)
	ready, err := first.ListTasksReadyToRun(ctx, 10, nil)
	require.NoError(t, err)
	require.Len(t, ready, taskCount)
	for _, info := range ready {
		require.EqualValues(t, 1, info.GenerationID)
	}
}
