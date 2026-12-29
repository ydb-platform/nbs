package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	grpc_codes "google.golang.org/grpc/codes"
)

////////////////////////////////////////////////////////////////////////////////

type stateTransition struct {
	lastState *TaskState
	newState  TaskState
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) reserveTaskID(
	ctx context.Context,
	session *persistence.Session,
	state TaskState,
) (string, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)

	// TODO: Return account_id check when NBS-1419 is resolved.
	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $idempotency_key as Utf8;

		select task_id
		from task_ids
		where idempotency_key = $idempotency_key
	`, s.tablesPath),
		persistence.ValueParam("$idempotency_key", persistence.UTF8Value(state.IdempotencyKey)),
	)
	if err != nil {
		return "", err
	}
	defer res.Close()

	if res.NextResultSet(ctx) && res.NextRow() {
		err = tx.Commit(ctx)
		if err != nil {
			return "", err
		}

		var id string
		err = res.ScanNamed(
			persistence.OptionalWithDefault("task_id", &id),
		)
		if err != nil {
			return "", err
		}

		logging.Info(
			ctx,
			"Existing taskID %v for idempotencyKey %v accountID %v",
			id,
			state.IdempotencyKey,
			state.AccountID,
		)
		return id, nil
	}

	err = s.checkSchedulingIsEnabled(ctx, state.TaskType)
	if err != nil {
		return "", err
	}

	id := generateTaskID()

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $task_id as Utf8;
		declare $idempotency_key as Utf8;
		declare $account_id as Utf8;

		upsert into task_ids
			(task_id,
			idempotency_key,
			account_id)
		values
			($task_id,
			 $idempotency_key,
			 $account_id)
	`, s.tablesPath),
		persistence.ValueParam("$task_id", persistence.UTF8Value(id)),
		persistence.ValueParam("$idempotency_key", persistence.UTF8Value(state.IdempotencyKey)),
		persistence.ValueParam("$account_id", persistence.UTF8Value(state.AccountID)),
	)
	if err != nil {
		return "", err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return "", err
	}

	logging.Info(
		ctx,
		"New taskID %v for idempotencyKey %v accountID %v",
		id,
		state.IdempotencyKey,
		state.AccountID,
	)

	return id, nil
}

func (s *storageYDB) deleteFromTable(
	ctx context.Context,
	tx *persistence.Transaction,
	tableName string,
	id string,
) error {

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		delete from %v
		where id = $id
	`, s.tablesPath, tableName),
		persistence.ValueParam("$id", persistence.UTF8Value(id)),
	)
	return err
}

func (s *storageYDB) updateReadyToExecute(
	ctx context.Context,
	tx *persistence.Transaction,
	tableName string,
	status TaskStatus,
	transitions []stateTransition,
) error {

	var values []persistence.Value

	for _, t := range transitions {
		if t.lastState != nil &&
			t.lastState.Status != t.newState.Status &&
			t.lastState.Status == status {

			values = append(values, persistence.StructValue(
				persistence.StructFieldValue("id", persistence.UTF8Value(t.lastState.ID)),
			))
		}
	}

	if len(values) != 0 {
		_, err := tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $values as List<Struct<id: Utf8>>;

			delete from %v on
			select *
			from AS_TABLE($values)
		`, s.tablesPath, tableName),
			persistence.ValueParam("$values", persistence.ListValue(values...)),
		)
		if err != nil {
			return err
		}
	}

	values = nil

	for _, t := range transitions {
		if t.newState.Status != status {
			// Table is not affected by transition.
			continue
		}

		if t.lastState != nil &&
			t.lastState.Status == t.newState.Status &&
			t.lastState.GenerationID == t.newState.GenerationID {

			// Nothing to update.
			continue
		}

		values = append(values, persistence.StructValue(
			persistence.StructFieldValue("id", persistence.UTF8Value(t.newState.ID)),
			persistence.StructFieldValue("generation_id", persistence.Uint64Value(t.newState.GenerationID)),
			persistence.StructFieldValue("task_type", persistence.UTF8Value(t.newState.TaskType)),
			persistence.StructFieldValue("zone_id", persistence.UTF8Value(t.newState.ZoneID)),
		))
	}

	if len(values) == 0 {
		return nil
	}

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $values as List<%v>;

		upsert into %v
		select *
		from AS_TABLE($values)
	`, s.tablesPath, readyToExecuteStructTypeString(), tableName),
		persistence.ValueParam("$values", persistence.ListValue(values...)),
	)
	return err
}

func (s *storageYDB) updateReadyToRunDelayed(
	ctx context.Context,
	tx *persistence.Transaction,
	transitions []stateTransition,
) error {

	var values []persistence.Value

	for _, t := range transitions {
		if t.lastState != nil &&
			t.lastState.Status != t.newState.Status &&
			t.lastState.Status == TaskStatusReadyToRunDelayed {

			values = append(values, persistence.StructValue(
				persistence.StructFieldValue("available_at", persistence.TimestampValue(t.lastState.AvailableAt)),
				persistence.StructFieldValue("id", persistence.UTF8Value(t.lastState.ID)),
			))
		}
	}

	if len(values) != 0 {
		_, err := tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $values as List<Struct<available_at: Timestamp, id: Utf8>>;

			delete from ready_to_run_delayed on
			select *
			from AS_TABLE($values)
		`, s.tablesPath),
			persistence.ValueParam("$values", persistence.ListValue(values...)),
		)
		if err != nil {
			return err
		}
	}

	values = nil

	for _, t := range transitions {
		if t.newState.Status != TaskStatusReadyToRunDelayed {
			// Table is not affected by transition.
			continue
		}

		if t.lastState != nil &&
			t.lastState.Status == t.newState.Status &&
			t.lastState.GenerationID == t.newState.GenerationID {

			// Nothing to update.
			continue
		}

		values = append(values, persistence.StructValue(
			persistence.StructFieldValue("available_at", persistence.TimestampValue(t.newState.AvailableAt)),
			persistence.StructFieldValue("id", persistence.UTF8Value(t.newState.ID)),
			persistence.StructFieldValue("generation_id", persistence.Uint64Value(t.newState.GenerationID)),
			persistence.StructFieldValue("task_type", persistence.UTF8Value(t.newState.TaskType)),
			persistence.StructFieldValue("zone_id", persistence.UTF8Value(t.newState.ZoneID)),
		))
	}

	if len(values) == 0 {
		return nil
	}

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $values as List<%v>;

		upsert into ready_to_run_delayed
		select *
		from AS_TABLE($values)
	`, s.tablesPath, readyToRunDelayedStructTypeString()),
		persistence.ValueParam("$values", persistence.ListValue(values...)),
	)
	return err
}

func (s *storageYDB) updateExecuting(
	ctx context.Context,
	tx *persistence.Transaction,
	tableName string,
	status TaskStatus,
	transitions []stateTransition,
) error {

	var values []persistence.Value

	for _, t := range transitions {
		if t.lastState != nil &&
			t.lastState.Status != t.newState.Status &&
			t.lastState.Status == status {

			values = append(values, persistence.StructValue(
				persistence.StructFieldValue("id", persistence.UTF8Value(t.lastState.ID)),
			))
		}
	}

	if len(values) != 0 {
		_, err := tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $values as List<Struct<id: Utf8>>;

			delete from %v on
			select *
			from AS_TABLE($values)
		`, s.tablesPath, tableName),
			persistence.ValueParam("$values", persistence.ListValue(values...)),
		)
		if err != nil {
			return err
		}
	}

	values = nil

	for _, t := range transitions {
		if t.newState.Status != status {
			// Table is not affected by transition.
			continue
		}

		if t.lastState != nil &&
			t.lastState.Status == t.newState.Status &&
			t.lastState.GenerationID == t.newState.GenerationID &&
			t.lastState.ModifiedAt == t.newState.ModifiedAt {

			// Nothing to update.
			continue
		}

		values = append(values, persistence.StructValue(
			persistence.StructFieldValue("id", persistence.UTF8Value(t.newState.ID)),
			persistence.StructFieldValue("generation_id", persistence.Uint64Value(t.newState.GenerationID)),
			persistence.StructFieldValue("modified_at", persistence.TimestampValue(t.newState.ModifiedAt)),
			persistence.StructFieldValue("task_type", persistence.UTF8Value(t.newState.TaskType)),
			persistence.StructFieldValue("zone_id", persistence.UTF8Value(t.newState.ZoneID)),
		))
	}

	if len(values) == 0 {
		return nil
	}

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $values as List<%v>;

		upsert into %v
		select *
		from AS_TABLE($values)
	`, s.tablesPath, executingStructTypeString(), tableName),
		persistence.ValueParam("$values", persistence.ListValue(values...)),
	)
	return err
}

func (s *storageYDB) updateEnded(
	ctx context.Context,
	tx *persistence.Transaction,
	transitions []stateTransition,
) error {

	// NOTE: deletion from 'ended' table is forbidden.

	var values []persistence.Value

	for _, t := range transitions {
		if !IsEnded(t.newState.Status) {
			// Table is not affected by transition.
			continue
		}

		if t.lastState != nil &&
			t.lastState.Status == t.newState.Status {
			// Nothing to update.
			continue
		}

		values = append(values, persistence.StructValue(
			persistence.StructFieldValue("ended_at", persistence.TimestampValue(t.newState.EndedAt)),
			persistence.StructFieldValue("id", persistence.UTF8Value(t.newState.ID)),
			persistence.StructFieldValue("idempotency_key", persistence.UTF8Value(t.newState.IdempotencyKey)),
			persistence.StructFieldValue("account_id", persistence.UTF8Value(t.newState.AccountID)),
		))
	}

	if len(values) == 0 {
		return nil
	}

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $values as List<Struct<ended_at: Timestamp, id: Utf8, idempotency_key: Utf8, account_id: Utf8>>;

		upsert into ended
		select *
		from AS_TABLE($values)
	`, s.tablesPath),
		persistence.ValueParam("$values", persistence.ListValue(values...)),
	)
	return err
}

func (s *storageYDB) updateTaskStates(
	ctx context.Context,
	tx *persistence.Transaction,
	transitions []stateTransition,
) error {

	err := s.updateReadyToExecute(
		ctx,
		tx,
		"ready_to_run",
		TaskStatusReadyToRun,
		transitions,
	)
	if err != nil {
		return err
	}

	err = s.updateReadyToRunDelayed(
		ctx,
		tx,
		transitions,
	)
	if err != nil {
		return err
	}

	err = s.updateExecuting(
		ctx,
		tx,
		"running",
		TaskStatusRunning,
		transitions,
	)
	if err != nil {
		return err
	}

	err = s.updateReadyToExecute(
		ctx,
		tx,
		"ready_to_cancel",
		TaskStatusReadyToCancel,
		transitions,
	)
	if err != nil {
		return err
	}

	err = s.updateExecuting(
		ctx,
		tx,
		"cancelling",
		TaskStatusCancelling,
		transitions,
	)
	if err != nil {
		return err
	}

	err = s.updateEnded(ctx, tx, transitions)
	if err != nil {
		return err
	}

	values := make([]persistence.Value, 0, len(transitions))
	for _, t := range transitions {
		values = append(values, t.newState.structValue())
	}

	if len(values) == 0 {
		return nil
	}

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $values as List<%v>;

		upsert into tasks
		select *
		from AS_TABLE($values)
	`, s.tablesPath, taskStateStructTypeString()),
		persistence.ValueParam("$values", persistence.ListValue(values...)),
	)
	return err
}

func (s *storageYDB) updateTaskEvents(
	ctx context.Context,
	tx *persistence.Transaction,
	taskID string,
	events []int64,
) error {

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;
		declare $events as String;

		update tasks
		set events = $events
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
		persistence.ValueParam("$events", persistence.BytesValue(common.MarshalInts(events))),
	)
	return err
}

func (s *storageYDB) prepareUnfinishedDependencies(
	ctx context.Context,
	tx *persistence.Transaction,
	state *TaskState,
) ([]stateTransition, error) {

	var transitions []stateTransition

	dependencyIDs := state.Dependencies.List()
	for _, id := range dependencyIDs {
		res, err := tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $id as Utf8;
			declare $finished_status as Int64;
			declare $ready_to_run_delayed_status as Int64;

			select *
			from tasks
			where id = $id and (
				status < $finished_status or
				status = $ready_to_run_delayed_status
			)
		`, s.tablesPath),
			persistence.ValueParam("$id", persistence.UTF8Value(id)),
			persistence.ValueParam(
				"$finished_status",
				persistence.Int64Value(int64(TaskStatusFinished)),
			),
			persistence.ValueParam(
				"$ready_to_run_delayed_status",
				persistence.Int64Value(int64(TaskStatusReadyToRunDelayed)),
			),
		)
		if err != nil {
			return []stateTransition{}, err
		}
		defer res.Close()

		dependencies, err := s.scanTaskStates(ctx, res)
		if err != nil {
			return []stateTransition{}, err
		}

		if len(dependencies) == 0 {
			state.Dependencies.Remove(id)
		} else {
			newState := dependencies[0].DeepCopy()
			newState.dependants.Add(state.ID)

			transitions = append(transitions, stateTransition{
				lastState: &dependencies[0],
				newState:  newState,
			})
		}
	}

	return transitions, nil
}

func readyToRunStatus(state *TaskState, now time.Time) TaskStatus {
	if state.FirstRunStartedAt.IsZero() && state.AvailableAt.After(now) {
		return TaskStatusReadyToRunDelayed
	}

	return TaskStatusReadyToRun
}

func (s *storageYDB) prepareCreateTask(
	ctx context.Context,
	tx *persistence.Transaction,
	state *TaskState,
) ([]stateTransition, error) {

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(state.ID)),
	)
	if err != nil {
		return []stateTransition{}, err
	}
	defer res.Close()

	existingStates, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return []stateTransition{}, err
	}

	if len(existingStates) != 0 {
		logging.Info(
			ctx,
			"task with id=%v already exists",
			state.ID,
		)

		existingState := existingStates[0]
		if state.TaskType != existingState.TaskType {
			err = tx.Commit(ctx)
			if err != nil {
				return []stateTransition{}, err
			}

			return []stateTransition{}, errors.NewNonRetriableErrorf(
				`cannot create task with type=%v, because task with same id=%v,
				 but different type=%v already exists`,
				state.TaskType,
				state.ID,
				existingState.TaskType,
			)
		}

		if !bytes.Equal(state.Request, existingState.Request) {
			err = tx.Commit(ctx)
			if err != nil {
				return []stateTransition{}, err
			}

			return []stateTransition{}, errors.NewNonRetriableErrorf(
				`cannot create task with request=%s, because task with same id=%v,
				 but different request=%s already exists`,
				base64.StdEncoding.EncodeToString(state.Request),
				state.ID,
				base64.StdEncoding.EncodeToString(existingState.Request),
			)
		}

		return []stateTransition{}, nil
	}

	state.ChangedStateAt = state.CreatedAt

	transitions, err := s.prepareUnfinishedDependencies(ctx, tx, state)
	if err != nil {
		return []stateTransition{}, err
	}

	if len(transitions) != 0 {
		// Switch to "sleeping" state until dependencies are resolved.
		switch {
		case state.Status == TaskStatusReadyToRun || state.Status == TaskStatusRunning:
			state.Status = TaskStatusWaitingToRun

		case state.Status == TaskStatusReadyToCancel || state.Status == TaskStatusCancelling:
			state.Status = TaskStatusWaitingToCancel
		}
	}

	if state.Status == TaskStatusReadyToRun {
		state.Status = readyToRunStatus(state, time.Now())
	}

	return append(transitions, stateTransition{
		lastState: nil,
		newState:  *state,
	}), nil
}

func (s *storageYDB) createTask(
	ctx context.Context,
	session *persistence.Session,
	state TaskState,
) (string, error) {

	if len(state.IdempotencyKey) == 0 {
		return "", errors.NewNonRetriableErrorf(
			"failed to create task without IdempotencyKey",
		)
	}

	// TODO: NBS-1419: Temporarily disable accountID check because we have
	// idempotency problem.
	state.AccountID = ""

	taskID, err := s.reserveTaskID(ctx, session, state)
	if err != nil {
		return "", err
	}

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)

	state.ID = taskID

	transitions, err := s.prepareCreateTask(ctx, tx, &state)
	if err != nil {
		return "", err
	}

	created := false

	if len(transitions) != 0 {
		// If the task type has been disabled after the task id was reserved,
		// but before the task was scheduled, the task creation should be interrupted.
		// We need an atomic cutover (no tasks are scheduled for the disabled tasks after they are disabled).
		err = s.checkSchedulingIsEnabled(ctx, state.TaskType)
		if err != nil {
			return "", err
		}

		err = s.updateTaskStates(ctx, tx, transitions)
		if err != nil {
			return "", err
		}

		created = true
	}

	err = tx.Commit(ctx)
	if err != nil {
		return "", err
	}

	if created {
		s.metrics.OnTaskCreated(state, 1)
	}

	return taskID, nil
}

func (s *storageYDB) addRegularTasks(
	ctx context.Context,
	tx *persistence.Transaction,
	state TaskState,
	count int,
) error {

	var err error
	transitions := make([]stateTransition, 0, count)

	for i := 0; i < count; i++ {
		st := state
		st.ID = generateTaskID()

		var t []stateTransition
		t, err = s.prepareCreateTask(ctx, tx, &st)
		if err != nil {
			return err
		}

		transitions = append(transitions, t...)
	}

	if len(transitions) == 0 {
		return nil
	}

	return s.updateTaskStates(ctx, tx, transitions)
}

func (s *storageYDB) createRegularTasks(
	ctx context.Context,
	session *persistence.Session,
	state TaskState,
	schedule TaskSchedule,
) error {

	state.Regular = true

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $task_type as Utf8;

		select *
		from schedules
		where task_type = $task_type
	`, s.tablesPath),
		persistence.ValueParam("$task_type", persistence.UTF8Value(state.TaskType)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	var schState *scheduleState

	for res.NextResultSet(ctx) {
		for res.NextRow() {
			schState = new(scheduleState)

			err = res.ScanNamed(
				persistence.OptionalWithDefault("task_type", &schState.taskType),
				persistence.OptionalWithDefault("scheduled_at", &schState.scheduledAt),
				persistence.OptionalWithDefault("tasks_inflight", &schState.tasksInflight),
			)
			if err != nil {
				return err
			}
		}
	}

	if schState != nil && schState.tasksInflight != 0 {
		// Some tasks are in-flight, nothing to do.
		return tx.Commit(ctx)
	}

	shouldSchedule := false

	if schedule.UseCrontab {
		year, month, day := state.CreatedAt.UTC().Date()
		hour, min, _ := state.CreatedAt.UTC().Clock()

		if schState != nil {
			lastRunYear, lastRunMonth, lastRunDay := schState.scheduledAt.UTC().Date()

			if year > lastRunYear || (year == lastRunYear && month > lastRunMonth) ||
				(year == lastRunYear && month == lastRunMonth && day > lastRunDay) {
				if hour >= schedule.Hour && min >= schedule.Min {
					shouldSchedule = true
				}
			}
		} else {
			if hour >= schedule.Hour && min >= schedule.Min {
				shouldSchedule = true
			}
		}
	} else {
		if schState != nil {
			schedulingTime := schState.scheduledAt.Add(schedule.ScheduleInterval)

			if state.CreatedAt.After(schedulingTime) {
				shouldSchedule = true
			}
		} else {
			shouldSchedule = true
		}
	}

	if shouldSchedule {
		err := s.addRegularTasks(ctx, tx, state, schedule.MaxTasksInflight)
		if err != nil {
			return err
		}

		newSchState := scheduleState{}
		newSchState.taskType = state.TaskType
		newSchState.tasksInflight = uint64(schedule.MaxTasksInflight)
		newSchState.scheduledAt = state.CreatedAt

		_, err = tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $task_type as Utf8;
			declare $scheduled_at as Timestamp;
			declare $tasks_inflight as Uint64;

			upsert into schedules (task_type, scheduled_at, tasks_inflight)
			values ($task_type, $scheduled_at, $tasks_inflight)
		`, s.tablesPath),
			persistence.ValueParam("$task_type", persistence.UTF8Value(newSchState.taskType)),
			persistence.ValueParam("$scheduled_at", persistence.TimestampValue(newSchState.scheduledAt)),
			persistence.ValueParam("$tasks_inflight", persistence.Uint64Value(newSchState.tasksInflight)),
		)
		if err != nil {
			return err
		}
	}

	err = tx.Commit(ctx)
	if err != nil {
		return err
	}

	if shouldSchedule {
		s.metrics.OnTaskCreated(state, schedule.MaxTasksInflight)
	}

	return nil
}

func (s *storageYDB) getTask(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
) (TaskState, error) {

	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return TaskState{}, err
	}
	defer res.Close()

	tasks, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return TaskState{}, err
	}

	if len(tasks) == 0 {
		return TaskState{}, errors.NewNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}

	return tasks[0], nil
}

func (s *storageYDB) getTaskByIdempotencyKey(
	ctx context.Context,
	session *persistence.Session,
	idempotencyKey string,
	accountID string,
) (TaskState, error) {

	if len(idempotencyKey) == 0 {
		return TaskState{}, errors.NewNonRetriableErrorf(
			"idempotencyKey should be defined",
		)
	}

	// TODO: Return account_id check when NBS-1419 is resolved.
	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $idempotency_key as Utf8;

		select task_id
		from task_ids
		where idempotency_key = $idempotency_key
	`, s.tablesPath),
		persistence.ValueParam("$idempotency_key", persistence.UTF8Value(idempotencyKey)),
	)
	if err != nil {
		return TaskState{}, err
	}
	defer res.Close()

	if !res.NextResultSet(ctx) || !res.NextRow() {
		return TaskState{}, errors.NewNonRetriableError(
			errors.NewNotFoundErrorWithIdempotencyKey(idempotencyKey),
		)
	}

	var id string
	err = res.ScanNamed(
		persistence.OptionalWithDefault("task_id", &id),
	)
	if err != nil {
		return TaskState{}, err
	}

	return s.getTask(ctx, session, id)
}

func (s *storageYDB) promoteDelayedTasks(
	ctx context.Context,
	session *persistence.Session,
	now time.Time,
	limit uint64,
) ([]TaskPromotion, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Limit the queue scan before looking up full task states. Every retry
	// selects and validates its own batch in the same transaction as the writes.
	//
	// Versions of disk-manager-admin predating delayed scheduling can mark
	// a task Finished via "tasks force-finish" without removing its delayed
	// queue entry. Remove keys that would block later batches only if the
	// task is missing or no longer delayed. A generation or deadline mismatch
	// alone does not justify deletion.
	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $now as Timestamp;
		declare $limit as Uint64;
		declare $delayed as Int64;

		$due = (
			select available_at, id, generation_id
			from ready_to_run_delayed
			where available_at <= $now
			order by available_at, id
			limit $limit
		);

		$batch = (
			select t.*, d.id as queue_id, d.available_at as queue_available_at,
				d.generation_id as queue_generation_id
			from $due as d
			left join tasks as t on t.id = d.id
		);

		select * without queue_id, queue_available_at, queue_generation_id
		from $batch
		where status = $delayed
			and generation_id = queue_generation_id
			and available_at = queue_available_at
			and available_at <= $now;

		delete from ready_to_run_delayed on
		select queue_available_at as available_at, queue_id as id
		from $batch
		where id is null or status != $delayed
	`, s.tablesPath),
		persistence.ValueParam("$now", persistence.TimestampValue(now)),
		persistence.ValueParam("$limit", persistence.Uint64Value(limit)),
		persistence.ValueParam(
			"$delayed",
			persistence.Int64Value(int64(TaskStatusReadyToRunDelayed)),
		),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return nil, err
	}
	if err := res.Err(); err != nil {
		return nil, err
	}
	if len(states) == 0 {
		// The batch may have contained only obsolete keys.
		return nil, tx.Commit(ctx)
	}

	transitions := make([]stateTransition, 0, len(states))
	for i := range states {
		state := states[i].DeepCopy()
		state.Status = TaskStatusReadyToRun
		state.GenerationID++
		state.ModifiedAt = now
		state.ChangedStateAt = now
		transitions = append(transitions, stateTransition{
			lastState: &states[i],
			newState:  state,
		})
	}

	if err := s.updateTaskStates(ctx, tx, transitions); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	promotedAt := time.Now()
	promotions := make([]TaskPromotion, 0, len(states))
	for _, state := range states {
		promotions = append(promotions, TaskPromotion{
			TaskType: state.TaskType,
			Delay:    promotedAt.Sub(state.AvailableAt),
		})
	}
	return promotions, nil
}

func (s *storageYDB) listTasks(
	ctx context.Context,
	session *persistence.Session,
	tableName string,
	limit uint64,
	taskTypeWhitelist []string,
) ([]TaskInfo, error) {

	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $limit as Uint64;
		declare $type_white_list as List<Utf8>;
		declare $zone_ids as List<Utf8>;

		select *
		from %v
		where
			(ListLength($type_white_list) == 0 or task_type in $type_white_list) and
			(Len(zone_id) == 0 or zone_id in $zone_ids)
		limit $limit
	`, s.tablesPath, tableName),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(limit))),
		persistence.ValueParam("$type_white_list", strListValue(taskTypeWhitelist)),
		persistence.ValueParam("$zone_ids", strListValue(s.ZoneIDs)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskInfosStream(ctx, res)
}

func (s *storageYDB) getDelayedTaskStats(
	ctx context.Context,
	session *persistence.Session,
	now time.Time,
) (DelayedTaskStats, error) {

	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $now as Timestamp;

		$queue = (
			select IF(available_at <= $now,
				DateTime::ToMicroseconds($now - available_at) / 1000000.0
			) as overdue_seconds
			from ready_to_run_delayed
		);

		select
			count(*) as total,
			count(overdue_seconds) as due,
			sum(overdue_seconds) as total_overdue_seconds,
			max(overdue_seconds) as max_overdue_seconds
		from $queue
	`, s.tablesPath),
		persistence.ValueParam("$now", persistence.TimestampValue(now)),
	)
	if err != nil {
		return DelayedTaskStats{}, err
	}
	defer res.Close()

	if !res.NextResultSet(ctx) || !res.NextRow() {
		if err := res.Err(); err != nil {
			return DelayedTaskStats{}, err
		}
		return DelayedTaskStats{}, errors.NewNonRetriableErrorf("missing delayed task stats")
	}

	var stats DelayedTaskStats
	err = res.ScanNamed(
		persistence.OptionalWithDefault("total", &stats.Total),
		persistence.OptionalWithDefault("due", &stats.Due),
		persistence.OptionalWithDefault("total_overdue_seconds", &stats.TotalOverdueSeconds),
		persistence.OptionalWithDefault("max_overdue_seconds", &stats.MaxOverdueSeconds),
	)
	return stats, err
}

func (s *storageYDB) listHangingTasks(
	ctx context.Context,
	session *persistence.Session,
	limit uint64,
) ([]TaskInfo, error) {

	now := time.Now()
	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $limit as Uint64;
		declare $except_task_types as List<Utf8>;
		declare $hanging_task_timeout as Interval;
		declare $hanging_task_timeout_by_type as List<Struct<
			task_type: Utf8,
			timeout: Interval
		>>;
		declare $inflight_hanging_task_timeout as Interval;
		declare $stalling_hanging_task_timeout as Interval;
		declare $missed_estimates_until_task_is_hanging as Uint64;
		declare $now as Timestamp;
		declare $ready_to_cancel as Int64;
		declare $cancelled as Int64;

		$task_ids = (
			select id from ready_to_run UNION ALL
			select id from running UNION ALL
			select id from ready_to_cancel UNION ALL
			select id from cancelling
		);

		select tasks.*
		from tasks
		left join AS_TABLE($hanging_task_timeout_by_type) as hanging_task_timeout_by_type
		on tasks.task_type == hanging_task_timeout_by_type.task_type
		where
			(tasks.id in $task_ids) and
			(tasks.task_type not in $except_task_types) and
			(
				($now - (case
					when tasks.available_at is null then tasks.created_at
					when tasks.status between $ready_to_cancel and $cancelled
						and tasks.first_run_started_at is null
					then COALESCE(tasks.cancel_requested_at, tasks.changed_state_at, tasks.created_at)
					else MAX_OF(tasks.created_at, tasks.available_at)
				end) >= COALESCE(
					hanging_task_timeout_by_type.timeout,
					$hanging_task_timeout
				)) or
				tasks.inflight_duration >= MAX_OF(
					tasks.estimated_inflight_duration * $missed_estimates_until_task_is_hanging,
					$inflight_hanging_task_timeout,
				) or
				tasks.stalling_duration >= MAX_OF(
					tasks.estimated_stalling_duration * $missed_estimates_until_task_is_hanging,
					$stalling_hanging_task_timeout,
				)
			)
		limit $limit;
	`, s.tablesPath),
		persistence.ValueParam("$limit", persistence.Uint64Value(limit)),
		persistence.ValueParam(
			"$except_task_types",
			strListValue(s.exceptHangingTaskTypes),
		),
		persistence.ValueParam(
			"$hanging_task_timeout",
			persistence.IntervalValue(s.hangingTaskTimeout),
		),
		persistence.ValueParam(
			"$hanging_task_timeout_by_type",
			durationByTaskTypeListValue(s.hangingTaskTimeoutByType),
		),
		persistence.ValueParam(
			"$inflight_hanging_task_timeout",
			persistence.IntervalValue(s.inflightHangingTaskTimeout),
		),
		persistence.ValueParam(
			"$stalling_hanging_task_timeout",
			persistence.IntervalValue(s.stallingHangingTaskTimeout),
		),
		persistence.ValueParam(
			"$missed_estimates_until_task_is_hanging",
			persistence.Uint64Value(s.missedEstimatesUntilTaskIsHanging),
		),
		persistence.ValueParam(
			"$ready_to_cancel",
			persistence.Int64Value(int64(TaskStatusReadyToCancel)),
		),
		persistence.ValueParam("$cancelled", persistence.Int64Value(int64(TaskStatusCancelled))),
		persistence.ValueParam("$now", persistence.TimestampValue(now)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskInfosStream(ctx, res)
}

func (s *storageYDB) listTasksStallingWhileExecuting(
	ctx context.Context,
	session *persistence.Session,
	excludingHostname string,
	tableName string,
	limit uint64,
	taskTypeWhitelist []string,
) ([]TaskInfo, error) {

	stallingTime := time.Now().Add(-s.taskStallingTimeout)
	// TODO: Use excludingHostname
	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $limit as Uint64;
		declare $stalling_time as Timestamp;
		declare $type_white_list as List<Utf8>;
		declare $zone_ids as List<Utf8>;

		select * from %v
		where
			(modified_at < $stalling_time) and
			(ListLength($type_white_list) == 0 or task_type in $type_white_list) and
			(Len(zone_id) == 0 or zone_id in $zone_ids)
		limit $limit
	`, s.tablesPath, tableName),
		persistence.ValueParam("$limit", persistence.Uint64Value(limit)),
		persistence.ValueParam("$stalling_time", persistence.TimestampValue(stallingTime)),
		persistence.ValueParam("$type_white_list", strListValue(taskTypeWhitelist)),
		persistence.ValueParam("$zone_ids", strListValue(s.ZoneIDs)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskInfosStream(ctx, res)
}

func (s *storageYDB) listTaskIDs(
	ctx context.Context,
	session *persistence.Session,
	tableName string,
	limit uint64,
	taskTypeWhitelist []string,
) ([]string, error) {

	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $limit as Uint64;
		declare $type_white_list as List<Utf8>;
		declare $zone_ids as List<Utf8>;

		select *
		from %v
		where
			(ListLength($type_white_list) == 0 or task_type in $type_white_list) and
			(Len(zone_id) == 0 or zone_id in $zone_ids)
		limit $limit
	`, s.tablesPath, tableName),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(limit))),
		persistence.ValueParam("$type_white_list", strListValue(taskTypeWhitelist)),
		persistence.ValueParam("$zone_ids", strListValue(s.ZoneIDs)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskIDsStream(ctx, res)
}

func (s *storageYDB) listFailedTasks(
	ctx context.Context,
	session *persistence.Session,
	since time.Time,
) ([]string, error) {

	res, err := session.StreamExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $since as Timestamp;

		$task_ids = (select id from ended where ended_at >= $since);

		select *
		from tasks
		where id in $task_ids and error_message != "" and not error_silent
	`, s.tablesPath),
		persistence.ValueParam("$since", persistence.TimestampValue(since)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskIDsStream(ctx, res)
}

func (s *storageYDB) listSlowTasks(
	ctx context.Context,
	session *persistence.Session,
	since time.Time,
	estimateMiss time.Duration,
) ([]string, error) {

	res, err := session.StreamExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		pragma AnsiInForEmptyOrNullableItemsCollections;
		declare $since as Timestamp;
		declare $estimateMiss as Interval;

		$task_ids = (select id from ended where ended_at >= $since);

		select *
		from tasks
		where
			id in $task_ids and
			(
				(
					estimated_inflight_duration != Interval("P0D")
					and (inflight_duration - estimated_inflight_duration) >= $estimateMiss
				)
				or (
					estimated_stalling_duration != Interval("P0D")
					and (stalling_duration - estimated_stalling_duration) >= $estimateMiss
				)
			)
		order by MAX_OF(
			IF(
				estimated_inflight_duration != Interval("P0D"),
				CAST(DateTime::ToSeconds(inflight_duration) AS Double) / DateTime::ToSeconds(estimated_inflight_duration),
				0.0,
			),
			IF(
				estimated_stalling_duration != Interval("P0D"),
				CAST(DateTime::ToSeconds(stalling_duration) AS Double) / DateTime::ToSeconds(estimated_stalling_duration),
				0.0,
			)
		) desc
	`, s.tablesPath),
		persistence.ValueParam("$since", persistence.TimestampValue(since)),
		persistence.ValueParam("$estimateMiss", persistence.IntervalValue(estimateMiss)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanTaskIDsStream(ctx, res)
}

func (s *storageYDB) lockTaskToExecute(
	ctx context.Context,
	session *persistence.Session,
	taskInfo TaskInfo,
	at time.Time,
	acceptableStatus func(TaskStatus) bool,
	newStatus TaskStatus,
	hostname string,
	runner string,
) (TaskState, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return TaskState{}, err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskInfo.ID)),
	)
	if err != nil {
		return TaskState{}, err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return TaskState{}, err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return TaskState{}, err
		}

		return TaskState{}, errors.NewNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskInfo.ID),
		)
	}

	state := states[0]
	if state.GenerationID != taskInfo.GenerationID {
		// NOTE: no need to commit here, because WrongGenerationError is
		// interpreted similar to RetriableError.
		return TaskState{}, errors.NewWrongGenerationError()
	}

	lastState := state.DeepCopy()

	if !acceptableStatus(lastState.Status) {
		err = tx.Commit(ctx)
		if err != nil {
			return TaskState{}, err
		}

		return TaskState{}, errors.NewNonRetriableErrorf(
			"invalid status %v",
			lastState.Status,
		)
	}

	state.Status = newStatus
	if newStatus == TaskStatusRunning && state.FirstRunStartedAt.IsZero() {
		state.FirstRunStartedAt = at
		state.FirstRun = true
	}
	state.GenerationID++
	state.LastHost = hostname
	state.LastRunner = runner
	state.ChangedStateAt = lastState.ChangedStateAt
	if lastState.Status != state.Status {
		state.ChangedStateAt = at
	} else {
		// This task was in running/cancelling state
		// and was picked up by the stalking runner
		state.StallingDuration += at.Sub(state.ModifiedAt)
	}

	state.ModifiedAt = at

	transition := stateTransition{
		lastState: &lastState,
		newState:  state,
	}
	err = s.updateTaskStates(ctx, tx, []stateTransition{transition})
	if err != nil {
		return TaskState{}, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return TaskState{}, err
	}

	return state, nil
}

func (s *storageYDB) prepareDependenciesToClear(
	ctx context.Context,
	tx *persistence.Transaction,
	state *TaskState,
) ([]stateTransition, error) {

	var transitions []stateTransition

	dependencyIDs := state.Dependencies.List()
	for _, id := range dependencyIDs {
		res, err := tx.Execute(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $id as Utf8;

			select *
			from tasks
			where id = $id
		`, s.tablesPath),
			persistence.ValueParam("$id", persistence.UTF8Value(id)),
		)
		if err != nil {
			return []stateTransition{}, err
		}
		defer res.Close()

		dependencies, err := s.scanTaskStates(ctx, res)
		if err != nil {
			return []stateTransition{}, err
		}

		state.Dependencies.Remove(id)

		if len(dependencies) != 0 {
			newState := dependencies[0].DeepCopy()
			newState.dependants.Remove(state.ID)

			transitions = append(transitions, stateTransition{
				lastState: &dependencies[0],
				newState:  newState,
			})
		}
	}

	return transitions, nil
}

func (s *storageYDB) prepareDependantsToWakeup(
	ctx context.Context,
	tx *persistence.Transaction,
	state *TaskState,
	at time.Time,
) ([]stateTransition, error) {

	var ids []persistence.Value
	for _, id := range state.dependants.List() {
		ids = append(ids, persistence.UTF8Value(id))
	}

	if len(ids) == 0 {
		return []stateTransition{}, nil
	}

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $ids as List<Utf8>;

		select *
		from tasks
		where id in $ids
	`, s.tablesPath),
		persistence.ValueParam("$ids", persistence.ListValue(ids...)),
	)
	if err != nil {
		return []stateTransition{}, err
	}
	defer res.Close()

	dependants, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return []stateTransition{}, err
	}

	var transitions []stateTransition

	for i := 0; i < len(dependants); i++ {
		newState := dependants[i].DeepCopy()
		newState.Dependencies.Remove(state.ID)

		if len(newState.Dependencies.Vals()) == 0 {
			// Return from "sleeping" state because dependencies are resolved.

			if newState.Status == TaskStatusWaitingToRun || newState.Status == TaskStatusWaitingToCancel {
				newState.WaitingDuration += at.Sub(newState.ChangedStateAt)
				newState.ModifiedAt = at
				newState.ChangedStateAt = at
				newState.GenerationID++

				if newState.Status == TaskStatusWaitingToRun {
					newState.Status = readyToRunStatus(&newState, at)
				} else {
					newState.Status = TaskStatusReadyToCancel
				}
			}
		}

		transitions = append(transitions, stateTransition{
			lastState: &dependants[i],
			newState:  newState,
		})

		state.dependants.Remove(dependants[i].ID)
	}

	return transitions, nil
}

func (s *storageYDB) markForCancellation(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
	at time.Time,
) (bool, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return false, err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return false, err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return false, err
		}

		return false, errors.NewNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}
	state := states[0]

	if state.NonCancellable {
		err = tx.Commit(ctx)
		if err != nil {
			return false, err
		}

		return false, errors.NewNonRetriableErrorf(
			"task is non-cancellable, if it is a cleanup task - consider using ForceFinish instead",
		)
	}

	if IsCancellingOrCancelled(state.Status) {
		err = tx.Commit(ctx)
		if err != nil {
			return false, err
		}

		return true, nil
	}

	if state.Status == TaskStatusFinished {
		return false, tx.Commit(ctx)
	}

	lastState := state.DeepCopy()

	// WaitingToCancel is already handled above
	if state.Status == TaskStatusWaitingToRun {
		state.WaitingDuration += at.Sub(state.ChangedStateAt)
	}
	state.Status = TaskStatusReadyToCancel
	state.GenerationID++
	state.ModifiedAt = at
	state.ChangedStateAt = at
	state.CancelRequestedAt = at
	state.ErrorMessage = "Cancelled by client"
	state.ErrorCode = grpc_codes.Canceled

	transitions, err := s.prepareDependenciesToClear(ctx, tx, &state)
	if err != nil {
		return false, err
	}

	wakeupTransitions, err := s.prepareDependantsToWakeup(ctx, tx, &state, at)
	if err != nil {
		return false, err
	}

	transitions = append(transitions, wakeupTransitions...)
	transitions = append(transitions, stateTransition{
		lastState: &lastState,
		newState:  state,
	})
	err = s.updateTaskStates(ctx, tx, transitions)
	if err != nil {
		return false, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return false, err
	}

	return true, nil
}

func (s *storageYDB) decrementRegularTasksInflight(
	ctx context.Context,
	tx *persistence.Transaction,
	taskType string,
) error {

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $task_type as Utf8;

		select *
		from schedules
		where task_type = $task_type
	`, s.tablesPath),
		persistence.ValueParam("$task_type", persistence.UTF8Value(taskType)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	found := false
	schState := scheduleState{}

	for res.NextResultSet(ctx) {
		for res.NextRow() {
			err = res.ScanNamed(
				persistence.OptionalWithDefault("task_type", &schState.taskType),
				persistence.OptionalWithDefault("scheduled_at", &schState.scheduledAt),
				persistence.OptionalWithDefault("tasks_inflight", &schState.tasksInflight),
			)
			if err != nil {
				return err
			}

			found = true
		}
	}

	if !found {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewNonRetriableErrorf("schedule %v is not found", taskType)
	}

	if schState.tasksInflight == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewNonRetriableErrorf(
			"schedule %v should have tasksInflight greater than zero",
			taskType,
		)
	}

	schState.tasksInflight--

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $task_type as Utf8;
		declare $scheduled_at as Timestamp;
		declare $tasks_inflight as Uint64;

		upsert into schedules (task_type, scheduled_at, tasks_inflight)
		values ($task_type, $scheduled_at, $tasks_inflight)
	`, s.tablesPath),
		persistence.ValueParam("$task_type", persistence.UTF8Value(schState.taskType)),
		persistence.ValueParam("$scheduled_at", persistence.TimestampValue(schState.scheduledAt)),
		persistence.ValueParam("$tasks_inflight", persistence.Uint64Value(schState.tasksInflight)),
	)
	return err
}

func (s *storageYDB) updateTaskTx(
	ctx context.Context,
	tx *persistence.Transaction,
	state TaskState,
) (TaskState, error) {

	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(ctx, s.updateTaskTimeout)
	defer cancel()

	logging.Info(ctx, "updating task with id %v", state.ID)
	defer func() {
		logging.Info(ctx, "finished updating task with id %v", state.ID)
	}()

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(state.ID)),
	)
	if err != nil {
		return TaskState{}, err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return TaskState{}, err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return TaskState{}, err
		}

		return TaskState{}, errors.NewNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(state.ID),
		)
	}

	lastState := states[0]

	if lastState.NonCancellable && IsCancellationRequested(state.Status) {
		err = tx.Commit(ctx)
		if err != nil {
			return TaskState{}, err
		}

		// It is forbidden to start the cancellation process for a
		// non-cancellable task
		return TaskState{}, errors.NewNonRetriableErrorf(
			"unexpected status for a non-cancellable task, got %v",
			TaskStatusToString(state.Status),
		)
	}

	if lastState.GenerationID != state.GenerationID {
		// NOTE: no need to commit here, because WrongGenerationError is
		// interpreted similar to RetriableError.
		return TaskState{}, errors.NewWrongGenerationError()
	}

	state.ReceivedAt = lastState.ReceivedAt
	state.AvailableAt = lastState.AvailableAt
	state.FirstRun = false
	state.FirstRunStartedAt = lastState.FirstRunStartedAt
	state.CancelRequestedAt = lastState.CancelRequestedAt
	state.ChangedStateAt = lastState.ChangedStateAt
	state.EndedAt = lastState.EndedAt

	// Always inherit dependants from previous state.
	state.dependants = lastState.dependants.DeepCopy()

	// It is forbidden to change Events via updateTask,
	// but we should return up-to-date Events value.
	state.Events = lastState.Events

	transitions, err := s.prepareUnfinishedDependencies(ctx, tx, &state)
	if err != nil {
		return TaskState{}, err
	}

	shouldInterruptTaskExecution := false

	if len(transitions) != 0 {
		// Switch to "sleeping" state until dependencies are resolved.
		switch state.Status {
		case TaskStatusRunning:
			state.Status = TaskStatusWaitingToRun
			shouldInterruptTaskExecution = true

		case TaskStatusCancelling:
			state.Status = TaskStatusWaitingToCancel
			shouldInterruptTaskExecution = true
		}
	}

	now := state.ModifiedAt

	if lastState.Status != state.Status {
		state.ChangedStateAt = now

		if IsEnded(state.Status) {
			state.EndedAt = now
		}

		if state.Status == TaskStatusReadyToCancel &&
			state.CancelRequestedAt.IsZero() {

			state.CancelRequestedAt = now
		}

		state.GenerationID++
	}

	if HasResult(state.Status) {
		dependants, err := s.prepareDependantsToWakeup(ctx, tx, &state, now)
		if err != nil {
			return TaskState{}, err
		}

		transitions = append(transitions, dependants...)
	}

	if IsEnded(state.Status) && state.Regular {
		err := s.decrementRegularTasksInflight(ctx, tx, state.TaskType)
		if err != nil {
			return TaskState{}, err
		}
	}

	transitions = append(transitions, stateTransition{
		lastState: &lastState,
		newState:  state,
	})
	err = s.updateTaskStates(ctx, tx, transitions)
	if err != nil {
		return TaskState{}, err
	}

	if shouldInterruptTaskExecution {
		err = tx.Commit(ctx)
		if err != nil {
			return TaskState{}, err
		}

		// State has been updated but execution is not possible within current
		// generation.
		return TaskState{}, errors.NewInterruptExecutionError()
	}

	// Returned state should have old generation id, this is needed to protect
	// task from further updating within current execution.
	state.GenerationID = lastState.GenerationID

	return state, nil
}

func (s *storageYDB) updateTaskWithPreparation(
	ctx context.Context,
	session *persistence.Session,
	state TaskState,
	preparation func(context.Context, *persistence.Transaction) error,
) (TaskState, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return TaskState{}, err
	}
	defer tx.Rollback(ctx)

	err = preparation(ctx, tx)
	if err != nil {
		return TaskState{}, err
	}

	state, err = s.updateTaskTx(ctx, tx, state)
	if err != nil {
		return TaskState{}, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return TaskState{}, err
	}

	s.metrics.OnTaskUpdated(ctx, state)
	return state, nil
}

func (s *storageYDB) updateTask(
	ctx context.Context,
	session *persistence.Session,
	state TaskState,
) (TaskState, error) {

	return s.updateTaskWithPreparation(
		ctx,
		session,
		state,
		func(context.Context, *persistence.Transaction) error {
			return nil
		},
	)
}

func (s *storageYDB) sendEvent(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
	event int64,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}

	state := states[0]

	alreadyExists := false
	for _, elem := range state.Events {
		if elem == event {
			alreadyExists = true
			break
		}
	}

	if !alreadyExists {
		state.Events = append(state.Events, event)
	}

	err = s.updateTaskEvents(ctx, tx, taskID, state.Events)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) clearEndedTasksChunk(
	ctx context.Context,
	session *persistence.Session,
	endedBefore time.Time,
	limit int,
) (bool, error) {

	res, err := session.ExecuteRW(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $ended_before as Timestamp;
			declare $limit as Uint64;

			$ended_tasks = (
				select * from ended
				where ended_at < $ended_before
				limit $limit
			);

			delete from ended
			on select ended_at, id from $ended_tasks;

			delete from task_ids
			on select idempotency_key, account_id from $ended_tasks;

			delete from tasks
			on select id from $ended_tasks;

			select count(*) as deleted_count from $ended_tasks;
		`, s.tablesPath),
		persistence.ValueParam("$ended_before", persistence.TimestampValue(endedBefore)),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(limit))),
	)
	if err != nil {
		return false, err
	}
	defer res.Close()

	var deletedCount uint64
	if res.NextResultSet(ctx) && res.NextRow() {
		err = res.ScanNamed(
			persistence.OptionalWithDefault("deleted_count", &deletedCount),
		)
		if err != nil {
			return false, err
		}
	}

	logging.Info(ctx, "Cleared %v ended tasks", deletedCount)

	return deletedCount > 0, nil
}

func (s *storageYDB) clearEndedTasks(
	ctx context.Context,
	session *persistence.Session,
	endedBefore time.Time,
	limit int,
) error {

	for {
		more, err := s.clearEndedTasksChunk(ctx, session, endedBefore, limit)
		if err != nil {
			return err
		}

		if !more {
			return nil
		}
	}
}

func (s *storageYDB) forceFinishTask(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}

	state := states[0]
	lastState := state.DeepCopy()

	if lastState.Status == TaskStatusFinished {
		// Should be idempotent.
		return tx.Commit(ctx)
	}

	now := time.Now()

	state.Status = TaskStatusFinished
	state.ErrorCode = grpc_codes.OK
	state.GenerationID++
	state.ModifiedAt = now
	state.ChangedStateAt = now
	state.EndedAt = now

	if state.Regular && !IsEnded(lastState.Status) {
		err = s.decrementRegularTasksInflight(ctx, tx, state.TaskType)
		if err != nil {
			return err
		}
	}

	transitions := []stateTransition{
		{
			lastState: &lastState,
			newState:  state,
		},
	}

	wakeupTransitions, err := s.prepareDependantsToWakeup(ctx, tx, &state, now)
	if err != nil {
		return err
	}

	transitions = append(transitions, wakeupTransitions...)

	err = s.updateTaskStates(ctx, tx, transitions)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) pauseTask(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}

	state := states[0]
	lastState := state.DeepCopy()

	if lastState.Status == TaskStatusWaitingToRun {
		// Should be idempotent.
		return tx.Commit(ctx)
	}

	if HasResult(lastState.Status) {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableErrorf(
			"invalid status %v",
			lastState.Status,
		)
	}

	now := time.Now()

	state.Status = TaskStatusWaitingToRun
	state.GenerationID++
	state.ModifiedAt = now
	state.ChangedStateAt = now

	transition := stateTransition{
		lastState: &lastState,
		newState:  state,
	}
	err = s.updateTaskStates(ctx, tx, []stateTransition{transition})
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) resumeTask(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from tasks
		where id = $id
	`, s.tablesPath),
		persistence.ValueParam("$id", persistence.UTF8Value(taskID)),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	states, err := s.scanTaskStates(ctx, res)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableError(
			errors.NewNotFoundErrorWithTaskID(taskID),
		)
	}

	state := states[0]
	lastState := state.DeepCopy()

	if HasResult(lastState.Status) {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableErrorf(
			"invalid status %v",
			lastState.Status,
		)
	}

	if lastState.Status != TaskStatusWaitingToRun {
		// Should be idempotent.
		return tx.Commit(ctx)
	}

	if lastState.Dependencies.Size() != 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableErrorf(
			"Task should not have unresolved dependencies",
		)
	}

	now := time.Now()

	state.Status = readyToRunStatus(&state, now)
	state.GenerationID++
	state.ModifiedAt = now
	state.ChangedStateAt = now

	transition := stateTransition{
		lastState: &lastState,
		newState:  state,
	}
	err = s.updateTaskStates(ctx, tx, []stateTransition{transition})
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) checkSchedulingIsEnabled(
	ctx context.Context,
	taskType string,
) error {

	if !common.Find(s.taskTypesWithDisabledScheduling, taskType) {
		return nil
	}

	logging.Info(
		ctx,
		"task of type %v is not created, because its scheduling is disabled",
		taskType,
	)
	return errors.NewInterruptExecutionError()
}

func (s *storageYDB) isTaskEnded(
	ctx context.Context,
	session *persistence.Session,
	taskID string,
) (bool, error) {

	state, err := s.getTask(ctx, session, taskID)
	if err != nil {
		return false, err
	}

	return IsEnded(state.Status), nil
}
