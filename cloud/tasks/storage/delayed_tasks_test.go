package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	tasks_config "github.com/ydb-platform/nbs/cloud/tasks/config"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	grpc_codes "google.golang.org/grpc/codes"
)

func requireStoredIDs(
	t *testing.T,
	ctx context.Context,
	db *persistence.YDBClient,
	config *tasks_config.TasksConfig,
	query string,
	ids ...string,
) {
	t.Helper()
	res, err := db.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		%v
	`, db.AbsolutePath(config.GetStorageFolder()), query))
	require.NoError(t, err)
	defer res.Close()
	actual, err := scanTaskIDsStream(ctx, res)
	require.NoError(t, err)
	require.ElementsMatch(t, ids, actual)
}

func TestTaskStatus(t *testing.T) {
	// The numeric codes are part of the persisted YDB format.
	for _, tc := range []struct {
		status                                                TaskStatus
		code                                                  uint32
		name                                                  string
		result, ended, cancelRequested, cancellingOrCancelled bool
	}{
		{TaskStatusReadyToRun, 0, "ready_to_run", false, false, false, false},
		{TaskStatusWaitingToRun, 1, "waiting_to_run", false, false, false, false},
		{TaskStatusRunning, 2, "running", false, false, false, false},
		{TaskStatusFinished, 3, "finished", true, true, false, false},
		{TaskStatusReadyToCancel, 4, "ready_to_cancel", true, false, true, true},
		{TaskStatusWaitingToCancel, 5, "waiting_to_cancel", true, false, true, true},
		{TaskStatusCancelling, 6, "cancelling", true, false, true, true},
		{TaskStatusCancelled, 7, "cancelled", true, true, false, true},
		{TaskStatusReadyToRunDelayed, 8, "ready_to_run_delayed", false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.code, uint32(tc.status))
			require.Equal(t, tc.name, TaskStatusToString(tc.status))
			require.Equal(t, tc.result, HasResult(tc.status))
			require.Equal(t, tc.ended, IsEnded(tc.status))
			require.Equal(t, tc.cancelRequested, IsCancellationRequested(tc.status))
			require.Equal(t, tc.cancellingOrCancelled, IsCancellingOrCancelled(tc.status))
		})
	}
}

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

	requireStoredIDs(t, ctx, db, config, `
		select d.id as id from ready_to_run_delayed as d
		join tasks as t on t.id = d.id where d.available_at = t.available_at
	`, id)

	// Even at the deadline a runner must wait for promotion.
	delayed := TaskInfo{ID: id, GenerationID: state.GenerationID}
	_, err = s.LockTaskToRun(ctx, delayed, due, "host", "runner")
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, fmt.Sprintf("invalid status %v", TaskStatusReadyToRunDelayed))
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

	firstLock := due.Add(time.Second)
	locked, err := s.LockTaskToRun(ctx, ready[0], firstLock, "host", "runner")
	require.NoError(t, err)
	require.True(t, locked.FirstRun)
	require.True(t, locked.FirstRunStartedAt.Equal(firstLock))

	// An update from a runner with missing or stale fields cannot move the deadline.
	locked.ReceivedAt = time.Time{}
	locked.AvailableAt = task.AvailableAt
	locked.FirstRunStartedAt = time.Time{}
	locked.CancelRequestedAt = firstLock
	locked, err = s.UpdateTask(ctx, locked)
	require.NoError(t, err)
	require.False(t, locked.FirstRun)

	// A replacement runner after a crash must not report another first run.
	s, err = NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)
	info := TaskInfo{ID: id, GenerationID: locked.GenerationID}
	locked, err = s.LockTaskToRun(ctx, info, due.Add(time.Minute), "host", "other")
	require.NoError(t, err)
	require.False(t, locked.FirstRun)
	require.True(t, locked.FirstRunStartedAt.Equal(firstLock))
	require.True(t, locked.ReceivedAt.Equal(receivedAt))
	require.True(t, locked.AvailableAt.Equal(due))
	require.Zero(t, locked.CancelRequestedAt)

	// Promotion and locking used a simulated future clock. Resume uses wall
	// time, so only FirstRunStartedAt prevents a second delay here.
	require.NoError(t, s.PauseTask(ctx, id))
	require.NoError(t, s.ResumeTask(ctx, id))
	state, err = s.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)
	require.True(t, state.AvailableAt.Equal(due))
	require.True(t, state.FirstRunStartedAt.Equal(firstLock))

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
	create := func(at time.Time, dependencies ...string) string {
		id, err := s.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			CreatedAt:      now,
			ModifiedAt:     now,
			AvailableAt:    at,
			Dependencies:   common.NewStringSet(dependencies...),
		})
		require.NoError(t, err)
		return id
	}
	checkQueue := func(ids ...string) {
		t.Helper()
		requireStoredIDs(t, ctx, db, config, "select id from ready_to_run_delayed", ids...)
	}

	dependency := create(due)
	id := create(due, dependency)
	alreadyDue := create(now, dependency)
	other := create(due)
	checkQueue(dependency, other)
	state, err := s.GetTask(ctx, id)
	require.NoError(t, err)
	require.Equal(t, TaskStatusWaitingToRun, state.Status)
	require.ElementsMatch(t, []string{dependency}, state.Dependencies.List())
	state, err = s.GetTask(ctx, dependency)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{id, alreadyDue}, state.dependants.List())
	require.NoError(t, s.ForceFinishTask(ctx, dependency))
	state, err = s.GetTask(ctx, dependency)
	require.NoError(t, err)
	require.Equal(t, TaskStatusFinished, state.Status)
	requireStoredIDs(t, ctx, db, config, "select id from ended", dependency)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", alreadyDue)
	require.NoError(t, s.PauseTask(ctx, alreadyDue))
	require.NoError(t, s.ResumeTask(ctx, alreadyDue))
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", alreadyDue)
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

	// A permanent execution error requests cancellation via UpdateTask.
	ready, err := s.ListTasksReadyToRun(ctx, 1, nil)
	require.NoError(t, err)
	require.Len(t, ready, 1)
	running, err := s.LockTaskToRun(ctx, ready[0], now, "host", "runner")
	require.NoError(t, err)
	running.Status = TaskStatusReadyToCancel
	running.ErrorCode = grpc_codes.Internal
	running.ModifiedAt = cancelAt
	_, err = s.UpdateTask(ctx, running)
	require.NoError(t, err)
	state, err = s.GetTask(ctx, alreadyDue)
	require.NoError(t, err)
	require.True(t, state.CancelRequestedAt.Equal(cancelAt))
	info := TaskInfo{ID: alreadyDue, GenerationID: state.GenerationID}
	cleanup, err := s.LockTaskToCancel(ctx, info, cancelAt.Add(time.Second), "host", "runner")
	require.NoError(t, err)
	cleanup.CancelRequestedAt = time.Time{}
	_, err = s.UpdateTask(ctx, cleanup)
	require.NoError(t, err)
	state, err = s.GetTask(ctx, alreadyDue)
	require.NoError(t, err)
	require.True(t, state.CancelRequestedAt.Equal(cancelAt))

	// Resume must restore the queue entry with the new generation so the
	// task can be promoted at its original deadline.
	resumed := create(due)
	require.NoError(t, s.PauseTask(ctx, resumed))
	require.NoError(t, s.ResumeTask(ctx, resumed))
	checkQueue(resumed)
	batch, err = s.PromoteDelayedTasks(ctx, due, 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	checkQueue()
	state, err = s.GetTask(ctx, resumed)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)
	require.True(t, state.AvailableAt.Equal(due))
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", resumed)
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

	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-2 * time.Hour)
	recent := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	create := func(createdAt, availableAt time.Time, dependencies ...string) string {
		t.Helper()
		id, err := s.CreateTask(ctx, TaskState{
			IdempotencyKey: getIdempotencyKeyForTest(t),
			TaskType:       "snapshot",
			CreatedAt:      createdAt,
			ModifiedAt:     createdAt,
			AvailableAt:    availableAt,
			Dependencies:   common.NewStringSet(dependencies...),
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

	// Use a backlog older than the timeout. Neither a recent promotion
	// nor waking up on a dependency should reset the age of a waiting task.
	late := createOverdueTask(t, ctx, s, "late", old)
	_, err = s.PromoteDelayedTasks(ctx, now, 1)
	require.NoError(t, err)
	dependency := create(now, future)
	awakened := create(old, old, dependency)

	// A cancellation can be picked up again and then wait for cleanup.
	// Keep both locks recent so stalling time alone cannot trigger the alarm.
	lockCancellation := func(at time.Time) TaskState {
		t.Helper()
		state, err := s.GetTask(ctx, earlyCancel)
		require.NoError(t, err)
		info := TaskInfo{ID: earlyCancel, GenerationID: state.GenerationID}
		locked, err := s.LockTaskToCancel(ctx, info, at, "host", "runner")
		require.NoError(t, err)
		require.True(t, locked.CancelRequestedAt.Equal(old))
		return locked
	}
	lockCancellation(recent)
	locked := lockCancellation(recent.Add(time.Second))
	locked.Dependencies.Add(dependency)
	_, err = s.UpdateTask(ctx, locked)
	require.ErrorIs(t, err, errors.NewInterruptExecutionError())
	require.NoError(t, s.ForceFinishTask(ctx, dependency))
	lockCancellation(time.Now())

	hanging, err := s.ListHangingTasks(ctx, 100)
	require.NoError(t, err)
	var ids []string
	for _, task := range hanging {
		ids = append(ids, task.ID)
	}
	require.ElementsMatch(t, []string{overdue, ordinary, earlyCancel, afterRun, late, awakened}, ids)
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

// Seed a backlog left by an offline worker. Normal creation would put an
// already due task directly in ready_to_run.
func createOverdueTask(t *testing.T, ctx context.Context, s Storage, taskType string, due time.Time) string {
	t.Helper()
	created := due.Add(-time.Minute)
	id, err := s.CreateTask(ctx, TaskState{
		IdempotencyKey: getIdempotencyKeyForTest(t),
		TaskType:       taskType,
		CreatedAt:      created,
		ModifiedAt:     created,
		AvailableAt:    due,
		Status:         TaskStatusReadyToRunDelayed,
	})
	require.NoError(t, err)
	return id
}

// Allow for YDB retries on slow builds, but bound each concurrent scenario.
const concurrentPromotionTimeout = 5 * time.Minute

func TestStorageYDBConcurrentPromotion(t *testing.T) {
	// Leave one task for the second batch so both workers must contribute.
	const batchLimit = 2
	const taskCount = batchLimit + 1

	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	first, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)
	second, err := NewStorage(config, empty.NewRegistry(), db)
	require.NoError(t, err)

	// Use a poll time distinct from wall time to catch delays measured
	// from the poll instead of the confirmed transaction.
	poll := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	deadlines := make(map[string]time.Time)
	var types, ids []string
	for i := 0; i < taskCount; i++ {
		taskType := fmt.Sprintf("snapshot-%d", i)
		due := poll.Add(-time.Duration(taskCount-i) * time.Second)
		deadlines[taskType] = due
		types = append(types, taskType)
		ids = append(ids, createOverdueTask(t, ctx, first, taskType, due))
	}

	type result struct {
		started, finished time.Time
		batch             []TaskPromotion
		err               error
	}
	storages := []Storage{first, second}
	promotionCtx, cancel := context.WithTimeout(ctx, concurrentPromotionTimeout)
	defer cancel()
	start := make(chan struct{})
	results := make(chan result, len(storages))
	for _, s := range storages {
		go func(s Storage) {
			<-start
			started := time.Now()
			batch, err := s.PromoteDelayedTasks(promotionCtx, poll, batchLimit)
			results <- result{started, time.Now(), batch, err}
		}(s)
	}
	close(start)
	var promoted []string
	for range storages {
		var r result
		select {
		case r = <-results:
		case <-promotionCtx.Done():
			t.Fatal("timed out waiting for concurrent promotion")
		}
		require.NoError(t, r.err)
		require.NotEmpty(t, r.batch)
		require.LessOrEqual(t, len(r.batch), batchLimit)
		var batchTypes []string
		var confirmedAt time.Time
		for _, promotion := range r.batch {
			batchTypes = append(batchTypes, promotion.TaskType)
			at := deadlines[promotion.TaskType].Add(promotion.Delay)
			require.WithinRange(t, at, r.started, r.finished)
			if confirmedAt.IsZero() {
				confirmedAt = at
			}
			require.True(t, at.Equal(confirmedAt))
		}
		// The join can reorder rows, but the full batch must contain the earliest deadlines.
		if len(r.batch) == batchLimit {
			require.ElementsMatch(t, types[:batchLimit], batchTypes)
		}
		promoted = append(promoted, batchTypes...)
	}
	require.ElementsMatch(t, types, promoted)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run_delayed")
	ready, err := first.ListTasksReadyToRun(ctx, taskCount, nil)
	require.NoError(t, err)
	var readyIDs []string
	for _, info := range ready {
		require.EqualValues(t, 1, info.GenerationID)
		readyIDs = append(readyIDs, info.ID)
	}
	require.ElementsMatch(t, ids, readyIDs)

	locked, err := first.LockTaskToRun(ctx, ready[0], time.Now(), "host", "runner")
	require.NoError(t, err)
	batch, err := second.PromoteDelayedTasks(ctx, time.Now(), batchLimit)
	require.NoError(t, err)
	require.Empty(t, batch)
	state, err := second.GetTask(ctx, locked.ID)
	require.NoError(t, err)
	require.Equal(t, TaskStatusRunning, state.Status)
	require.Equal(t, locked.GenerationID, state.GenerationID)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", readyIDs[1:]...)
}

func TestStorageYDBPromotionDuringPauseOrCancellation(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)

	for _, tc := range []struct {
		name string
		want TaskStatus
	}{
		{"pause", TaskStatusWaitingToRun},
		{"cancel", TaskStatusReadyToCancel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &tasks_config.TasksConfig{}
			s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
			require.NoError(t, err)
			now := time.Now().UTC().Truncate(time.Microsecond)
			id := createOverdueTask(t, ctx, s, "snapshot", now)

			promotionCtx, cancel := context.WithTimeout(ctx, concurrentPromotionTimeout)
			defer cancel()
			start := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				<-start
				_, err := s.PromoteDelayedTasks(promotionCtx, now, 1)
				done <- err
			}()
			close(start)
			if tc.want == TaskStatusWaitingToRun {
				err = s.PauseTask(promotionCtx, id)
			} else {
				_, err = s.MarkForCancellation(promotionCtx, id, now)
			}
			select {
			case promotionErr := <-done:
				require.NoError(t, promotionErr)
			case <-promotionCtx.Done():
				t.Fatalf("timed out waiting for promotion during %s", tc.name)
			}
			require.NoError(t, err)
			// Either commit order must leave the task out of both run queues.
			state, err := s.GetTask(ctx, id)
			require.NoError(t, err)
			require.Equal(t, tc.want, state.Status)
			requireStoredIDs(t, ctx, db, config, "select id from ready_to_run_delayed")
			requireStoredIDs(t, ctx, db, config, "select id from ready_to_run")
			if tc.want == TaskStatusReadyToCancel {
				requireStoredIDs(t, ctx, db, config, "select id from ready_to_cancel", id)
			}
		})
	}
}

func TestStorageYDBPromotionCleansObsoleteEntries(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)

	// The first two keys fill a whole batch ahead of the live task.
	const batchLimit = 2
	now := time.Now().UTC().Truncate(time.Second)
	liveAt := now.Add(-time.Second)
	orphanAt := liveAt.Add(-time.Second)
	finishedAt := orphanAt.Add(-time.Second)
	finished := createOverdueTask(t, ctx, s, "finished", finishedAt)
	require.NoError(t, s.ForceFinishTask(ctx, finished))
	before, err := s.GetTask(ctx, finished)
	require.NoError(t, err)
	live := createOverdueTask(t, ctx, s, "live", liveAt)

	// Match the finished task's generation and deadline so only its status
	// prevents promotion. The second key keeps the original generation (0)
	// and is already due, but falls outside the first batch.
	const orphan = "missing-task"
	res, err := db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $finished as Utf8;
		declare $generation as Uint64;
		declare $orphan as Utf8;
		declare $finished_at as Timestamp;
		declare $orphan_at as Timestamp;
		declare $now as Timestamp;

		upsert into ready_to_run_delayed (available_at, id, generation_id) values
			($finished_at, $finished, $generation),
			($orphan_at, $orphan, 0ul),
			($now, $finished, 0ul)
	`, db.AbsolutePath(config.GetStorageFolder())),
		persistence.ValueParam("$finished", persistence.UTF8Value(finished)),
		persistence.ValueParam("$generation", persistence.Uint64Value(before.GenerationID)),
		persistence.ValueParam("$orphan", persistence.UTF8Value(orphan)),
		persistence.ValueParam("$finished_at", persistence.TimestampValue(finishedAt)),
		persistence.ValueParam("$orphan_at", persistence.TimestampValue(orphanAt)),
		persistence.ValueParam("$now", persistence.TimestampValue(now)),
	)
	require.NoError(t, err)
	res.Close()

	const queue = "select id from ready_to_run_delayed"
	batch, err := s.PromoteDelayedTasks(ctx, finishedAt.Add(-time.Second), batchLimit)
	require.NoError(t, err)
	require.Empty(t, batch)
	requireStoredIDs(t, ctx, db, config, queue, finished, orphan, live, finished)

	// Cleanup must commit even when there are no promotions to report.
	batch, err = s.PromoteDelayedTasks(ctx, now, batchLimit)
	require.NoError(t, err)
	require.Empty(t, batch)
	requireStoredIDs(t, ctx, db, config, queue, live, finished)
	requireStoredIDs(t, ctx, db, config,
		fmt.Sprintf(`%s where available_at = Timestamp("%s")`, queue, now.Format(time.RFC3339)), finished)

	batch, err = s.PromoteDelayedTasks(ctx, now, batchLimit)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, "live", batch[0].TaskType)
	requireStoredIDs(t, ctx, db, config, queue)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", live)
	requireStoredIDs(t, ctx, db, config, "select id from ended", finished)
	requireStoredIDs(t, ctx, db, config, "select id from tasks", finished, live)
	state, err := s.GetTask(ctx, finished)
	require.NoError(t, err)
	require.Equal(t, TaskStatusFinished, state.Status)
	require.Equal(t, before.GenerationID, state.GenerationID)
	state, err = s.GetTask(ctx, live)
	require.NoError(t, err)
	require.Equal(t, TaskStatusReadyToRun, state.Status)
	require.EqualValues(t, 1, state.GenerationID)
}

func TestStorageYDBPromotionSkipsMismatchedEntries(t *testing.T) {
	ctx := newContext()
	db, err := newYDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	config := &tasks_config.TasksConfig{}
	s, err := newStorage(t, ctx, db, config, empty.NewRegistry())
	require.NoError(t, err)
	due := time.Now().UTC().Truncate(time.Microsecond)
	generation := createOverdueTask(t, ctx, s, "generation", due)
	deadline := createOverdueTask(t, ctx, s, "deadline", due)
	valid := createOverdueTask(t, ctx, s, "valid", due)
	// Change one field per task. Both deadlines are due, so only the
	// equality check can prevent promotion of the mismatched deadline.
	res, err := db.ExecuteRW(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $generation as Utf8;
		declare $deadline as Utf8;
		declare $earlier as Timestamp;
		update tasks set generation_id = generation_id + 1ul where id = $generation;
		update tasks set available_at = $earlier where id = $deadline
	`, db.AbsolutePath(config.GetStorageFolder())),
		persistence.ValueParam("$generation", persistence.UTF8Value(generation)),
		persistence.ValueParam("$deadline", persistence.UTF8Value(deadline)),
		persistence.ValueParam("$earlier", persistence.TimestampValue(due.Add(-time.Second))),
	)
	require.NoError(t, err)
	res.Close()

	const batchLimit = 3 // Include all rows regardless of their IDs.
	batch, err := s.PromoteDelayedTasks(ctx, due, batchLimit)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, "valid", batch[0].TaskType)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run", valid)
	requireStoredIDs(t, ctx, db, config, "select id from ready_to_run_delayed", generation, deadline)
	for _, id := range []string{generation, deadline} {
		state, err := s.GetTask(ctx, id)
		require.NoError(t, err)
		require.Equal(t, TaskStatusReadyToRunDelayed, state.Status)
	}
}
