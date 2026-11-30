package resources

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type filesystemQuotaStatus uint32

func (s *filesystemQuotaStatus) UnmarshalYDB(res persistence.RawValue) error {
	*s = filesystemQuotaStatus(res.Int64())
	return nil
}

// NOTE: These values are stored in DB, do not shuffle them around.
const (
	filesystemQuotaStatusCreating filesystemQuotaStatus = iota
	filesystemQuotaStatusReady    filesystemQuotaStatus = iota
	filesystemQuotaStatusDeleting filesystemQuotaStatus = iota
	filesystemQuotaStatusDeleted  filesystemQuotaStatus = iota
)

func filesystemQuotaStatusToString(status filesystemQuotaStatus) string {
	switch status {
	case filesystemQuotaStatusCreating:
		return "creating"
	case filesystemQuotaStatusReady:
		return "ready"
	case filesystemQuotaStatusDeleting:
		return "deleting"
	case filesystemQuotaStatusDeleted:
		return "deleted"
	}

	return fmt.Sprintf("unknown_%v", status)
}

////////////////////////////////////////////////////////////////////////////////

// This is mapped into a DB row. If you change this struct, make sure to update
// the mapping code.
type filesystemQuotaState struct {
	filesystemID  string
	quotaID       string
	maxBytes      uint64
	maxNodes      uint64
	createRequest []byte
	createTaskID  string
	creatingAt    time.Time
	createdAt     time.Time
	createdBy     string
	deleteTaskID  string
	deletingAt    time.Time
	deletedAt     time.Time

	status filesystemQuotaStatus
}

func (s *filesystemQuotaState) toFilesystemQuotaMeta() *FilesystemQuotaMeta {
	return &FilesystemQuotaMeta{
		FilesystemID: s.filesystemID,
		QuotaID:      s.quotaID,
		MaxBytes:     s.maxBytes,
		MaxNodes:     s.maxNodes,
		CreateTaskID: s.createTaskID,
		CreatingAt:   s.creatingAt,
		CreatedAt:    s.createdAt,
		CreatedBy:    s.createdBy,
		DeleteTaskID: s.deleteTaskID,
	}
}

func (s *filesystemQuotaState) structValue() persistence.Value {
	return persistence.StructValue(
		persistence.StructFieldValue(
			"filesystem_id",
			persistence.UTF8Value(s.filesystemID),
		),
		persistence.StructFieldValue("quota_id", persistence.UTF8Value(s.quotaID)),
		persistence.StructFieldValue("max_bytes", persistence.Uint64Value(s.maxBytes)),
		persistence.StructFieldValue("max_nodes", persistence.Uint64Value(s.maxNodes)),
		persistence.StructFieldValue(
			"create_request",
			persistence.StringValue(s.createRequest),
		),
		persistence.StructFieldValue(
			"create_task_id",
			persistence.UTF8Value(s.createTaskID),
		),
		persistence.StructFieldValue(
			"creating_at",
			persistence.TimestampValue(s.creatingAt),
		),
		persistence.StructFieldValue(
			"created_at",
			persistence.TimestampValue(s.createdAt),
		),
		persistence.StructFieldValue("created_by", persistence.UTF8Value(s.createdBy)),
		persistence.StructFieldValue(
			"delete_task_id",
			persistence.UTF8Value(s.deleteTaskID),
		),
		persistence.StructFieldValue(
			"deleting_at",
			persistence.TimestampValue(s.deletingAt),
		),
		persistence.StructFieldValue(
			"deleted_at",
			persistence.TimestampValue(s.deletedAt),
		),
		persistence.StructFieldValue(
			"status",
			persistence.Int64Value(int64(s.status)),
		),
	)
}

func scanFilesystemQuotaState(res persistence.Result) (state filesystemQuotaState, err error) {
	err = res.ScanNamed(
		persistence.OptionalWithDefault("filesystem_id", &state.filesystemID),
		persistence.OptionalWithDefault("quota_id", &state.quotaID),
		persistence.OptionalWithDefault("max_bytes", &state.maxBytes),
		persistence.OptionalWithDefault("max_nodes", &state.maxNodes),
		persistence.OptionalWithDefault("create_request", &state.createRequest),
		persistence.OptionalWithDefault("create_task_id", &state.createTaskID),
		persistence.OptionalWithDefault("creating_at", &state.creatingAt),
		persistence.OptionalWithDefault("created_at", &state.createdAt),
		persistence.OptionalWithDefault("created_by", &state.createdBy),
		persistence.OptionalWithDefault("delete_task_id", &state.deleteTaskID),
		persistence.OptionalWithDefault("deleting_at", &state.deletingAt),
		persistence.OptionalWithDefault("deleted_at", &state.deletedAt),
		persistence.OptionalWithDefault("status", &state.status),
	)
	return
}

func scanFilesystemQuotaStates(
	ctx context.Context,
	res persistence.Result,
) ([]filesystemQuotaState, error) {

	var states []filesystemQuotaState
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			state, err := scanFilesystemQuotaState(res)
			if err != nil {
				return nil, err
			}

			states = append(states, state)
		}
	}

	return states, nil
}

func filesystemQuotaStateStructTypeString() string {
	return `Struct<
		filesystem_id: Utf8,
		quota_id: Utf8,
		max_bytes: Uint64,
		max_nodes: Uint64,
		create_request: String,
		create_task_id: Utf8,
		creating_at: Timestamp,
		created_at: Timestamp,
		created_by: Utf8,
		delete_task_id: Utf8,
		deleting_at: Timestamp,
		deleted_at: Timestamp,
		status: Int64>`
}

func filesystemQuotaStateTableDescription() persistence.CreateTableDescription {
	return persistence.NewCreateTableDescription(
		persistence.WithColumn("filesystem_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("quota_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("max_bytes", persistence.Optional(persistence.TypeUint64)),
		persistence.WithColumn("max_nodes", persistence.Optional(persistence.TypeUint64)),
		persistence.WithColumn("create_request", persistence.Optional(persistence.TypeString)),
		persistence.WithColumn("create_task_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("creating_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("created_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("created_by", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("delete_task_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("deleting_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("deleted_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("status", persistence.Optional(persistence.TypeInt64)),
		persistence.WithPrimaryKeyColumn("filesystem_id", "quota_id"),
	)
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) getFilesystemQuotaStates(
	ctx context.Context,
	tx *persistence.Transaction,
	filesystemID string,
	quotaID string,
) ([]filesystemQuotaState, error) {

	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $filesystem_id as Utf8;
		declare $quota_id as Utf8;

		select *
		from quotas
		where filesystem_id = $filesystem_id and quota_id = $quota_id
	`, s.filesystemsPath),
		persistence.ValueParam(
			"$filesystem_id",
			persistence.UTF8Value(filesystemID),
		),
		persistence.ValueParam("$quota_id", persistence.UTF8Value(quotaID)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	return scanFilesystemQuotaStates(ctx, res)
}

func (s *storageYDB) upsertFilesystemQuotaState(
	ctx context.Context,
	tx *persistence.Transaction,
	state filesystemQuotaState,
) error {

	_, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $states as List<%v>;

		upsert into quotas
		select *
		from AS_TABLE($states)
	`, s.filesystemsPath, filesystemQuotaStateStructTypeString()),
		persistence.ValueParam(
			"$states",
			persistence.ListValue(state.structValue()),
		),
	)
	return err
}

func (s *storageYDB) createFilesystemQuota(
	ctx context.Context,
	session *persistence.Session,
	quota FilesystemQuotaMeta,
) (*FilesystemQuotaMeta, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	createRequest, err := proto.Marshal(quota.CreateRequest)
	if err != nil {
		return nil, errors.NewNonRetriableErrorf(
			"failed to marshal create request for quota %v of filesystem %v: %w",
			quota.QuotaID,
			quota.FilesystemID,
			err,
		)
	}

	// The filesystem row is read in the same transaction, so a quota can't be
	// created on a filesystem which is being deleted.
	res, err := tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $id as Utf8;

		select *
		from filesystems
		where id = $id
	`, s.filesystemsPath),
		persistence.ValueParam("$id", persistence.UTF8Value(quota.FilesystemID)),
	)
	if err != nil {
		return nil, err
	}
	defer res.Close()

	filesystemStates, err := scanFilesystemStates(ctx, res)
	if err != nil {
		return nil, err
	}

	if len(filesystemStates) == 0 ||
		filesystemStates[0].status != filesystemStatusReady {

		err = tx.Commit(ctx)
		if err != nil {
			return nil, err
		}

		return nil, errors.NewNonRetriableErrorf(
			"can't create quota %v, filesystem %v is not ready",
			quota.QuotaID,
			quota.FilesystemID,
		)
	}

	states, err := s.getFilesystemQuotaStates(ctx, tx, quota.FilesystemID, quota.QuotaID)
	if err != nil {
		return nil, err
	}

	if len(states) != 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return nil, err
		}

		state := states[0]

		if state.status >= filesystemQuotaStatusDeleting {
			logging.Info(
				ctx,
				"can't create already deleting/deleted quota %v of filesystem %v",
				quota.QuotaID,
				quota.FilesystemID,
			)
			return nil, errors.NewSilentNonRetriableErrorf(
				"can't create already deleting/deleted quota %v of filesystem %v",
				quota.QuotaID,
				quota.FilesystemID,
			)
		}

		// Check idempotency.
		if bytes.Equal(state.createRequest, createRequest) &&
			state.createTaskID == quota.CreateTaskID &&
			state.createdBy == quota.CreatedBy {

			return state.toFilesystemQuotaMeta(), nil
		}

		logging.Info(
			ctx,
			"quota with different params already exists, old=%v, new=%v",
			state,
			quota,
		)
		return nil, nil
	}

	state := filesystemQuotaState{
		filesystemID:  quota.FilesystemID,
		quotaID:       quota.QuotaID,
		maxBytes:      quota.MaxBytes,
		maxNodes:      quota.MaxNodes,
		createRequest: createRequest,
		createTaskID:  quota.CreateTaskID,
		creatingAt:    quota.CreatingAt,
		createdBy:     quota.CreatedBy,

		status: filesystemQuotaStatusCreating,
	}

	err = s.upsertFilesystemQuotaState(ctx, tx, state)
	if err != nil {
		return nil, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return nil, err
	}

	return state.toFilesystemQuotaMeta(), nil
}

func (s *storageYDB) filesystemQuotaCreated(
	ctx context.Context,
	session *persistence.Session,
	quota FilesystemQuotaMeta,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	states, err := s.getFilesystemQuotaStates(ctx, tx, quota.FilesystemID, quota.QuotaID)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewNonRetriableErrorf(
			"quota %v of filesystem %v is not found",
			quota.QuotaID,
			quota.FilesystemID,
		)
	}

	state := states[0]

	if state.status == filesystemQuotaStatusReady {
		// Nothing to do.
		return tx.Commit(ctx)
	}

	if state.status != filesystemQuotaStatusCreating {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewSilentNonRetriableErrorf(
			"quota %v of filesystem %v and status %v can't be created",
			quota.QuotaID,
			quota.FilesystemID,
			filesystemQuotaStatusToString(state.status),
		)
	}

	state.status = filesystemQuotaStatusReady
	state.createdAt = quota.CreatedAt

	err = s.upsertFilesystemQuotaState(ctx, tx, state)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) deleteFilesystemQuota(
	ctx context.Context,
	session *persistence.Session,
	filesystemID string,
	quotaID string,
	taskID string,
	deletingAt time.Time,
) (*FilesystemQuotaMeta, error) {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	states, err := s.getFilesystemQuotaStates(ctx, tx, filesystemID, quotaID)
	if err != nil {
		return nil, err
	}

	var state filesystemQuotaState

	if len(states) != 0 {
		state = states[0]

		if state.status >= filesystemQuotaStatusDeleting {
			// Quota already marked as deleting/deleted.

			err = tx.Commit(ctx)
			if err != nil {
				return nil, err
			}

			return state.toFilesystemQuotaMeta(), nil
		}
	}

	// A missing quota is marked as deleting too, so that it can't be created
	// by a create task which is still running.
	state.filesystemID = filesystemID
	state.quotaID = quotaID
	state.status = filesystemQuotaStatusDeleting
	state.deleteTaskID = taskID
	state.deletingAt = deletingAt

	err = s.upsertFilesystemQuotaState(ctx, tx, state)
	if err != nil {
		return nil, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return nil, err
	}

	return state.toFilesystemQuotaMeta(), nil
}

func (s *storageYDB) filesystemQuotaDeleted(
	ctx context.Context,
	session *persistence.Session,
	filesystemID string,
	quotaID string,
	deletedAt time.Time,
) error {

	tx, err := session.BeginRWTransaction(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	states, err := s.getFilesystemQuotaStates(ctx, tx, filesystemID, quotaID)
	if err != nil {
		return err
	}

	if len(states) == 0 {
		// It's possible that quota is already collected.
		return tx.Commit(ctx)
	}

	state := states[0]

	if state.status == filesystemQuotaStatusDeleted {
		// Nothing to do.
		return tx.Commit(ctx)
	}

	if state.status != filesystemQuotaStatusDeleting {
		err = tx.Commit(ctx)
		if err != nil {
			return err
		}

		return errors.NewNonRetriableErrorf(
			"quota %v of filesystem %v and status %v can't be deleted",
			quotaID,
			filesystemID,
			filesystemQuotaStatusToString(state.status),
		)
	}

	state.status = filesystemQuotaStatusDeleted
	state.deletedAt = deletedAt

	err = s.upsertFilesystemQuotaState(ctx, tx, state)
	if err != nil {
		return err
	}

	_, err = tx.Execute(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $deleted_at as Timestamp;
		declare $filesystem_id as Utf8;
		declare $quota_id as Utf8;

		upsert into deleted_quotas (deleted_at, filesystem_id, quota_id)
		values ($deleted_at, $filesystem_id, $quota_id)
	`, s.filesystemsPath),
		persistence.ValueParam("$deleted_at", persistence.TimestampValue(deletedAt)),
		persistence.ValueParam(
			"$filesystem_id",
			persistence.UTF8Value(filesystemID),
		),
		persistence.ValueParam("$quota_id", persistence.UTF8Value(quotaID)),
	)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *storageYDB) clearDeletedFilesystemQuotas(
	ctx context.Context,
	session *persistence.Session,
	deletedBefore time.Time,
	limit int,
) error {

	res, err := session.ExecuteRO(ctx, fmt.Sprintf(`
		--!syntax_v1
		pragma TablePathPrefix = "%v";
		declare $deleted_before as Timestamp;
		declare $limit as Uint64;

		select *
		from deleted_quotas
		where deleted_at < $deleted_before
		limit $limit
	`, s.filesystemsPath),
		persistence.ValueParam(
			"$deleted_before",
			persistence.TimestampValue(deletedBefore),
		),
		persistence.ValueParam("$limit", persistence.Uint64Value(uint64(limit))),
	)
	if err != nil {
		return err
	}
	defer res.Close()

	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var (
				deletedAt    time.Time
				filesystemID string
				quotaID      string
			)
			err = res.ScanNamed(
				persistence.OptionalWithDefault("deleted_at", &deletedAt),
				persistence.OptionalWithDefault("filesystem_id", &filesystemID),
				persistence.OptionalWithDefault("quota_id", &quotaID),
			)
			if err != nil {
				return err
			}

			_, err = session.ExecuteRW(ctx, fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%v";
				declare $deleted_at as Timestamp;
				declare $filesystem_id as Utf8;
				declare $quota_id as Utf8;
				declare $status as Int64;

				delete from quotas
				where filesystem_id = $filesystem_id and
					quota_id = $quota_id and
					status = $status;

				delete from deleted_quotas
				where deleted_at = $deleted_at and
					filesystem_id = $filesystem_id and
					quota_id = $quota_id
			`, s.filesystemsPath),
				persistence.ValueParam(
					"$deleted_at",
					persistence.TimestampValue(deletedAt),
				),
				persistence.ValueParam(
					"$filesystem_id",
					persistence.UTF8Value(filesystemID),
				),
				persistence.ValueParam("$quota_id", persistence.UTF8Value(quotaID)),
				persistence.ValueParam(
					"$status",
					persistence.Int64Value(int64(filesystemQuotaStatusDeleted)),
				),
			)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) CreateFilesystemQuota(
	ctx context.Context,
	quota FilesystemQuotaMeta,
) (*FilesystemQuotaMeta, error) {

	var created *FilesystemQuotaMeta

	err := s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			var err error
			created, err = s.createFilesystemQuota(ctx, session, quota)
			return err
		},
	)
	return created, err
}

func (s *storageYDB) FilesystemQuotaCreated(
	ctx context.Context,
	quota FilesystemQuotaMeta,
) error {

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.filesystemQuotaCreated(ctx, session, quota)
		},
	)
}

func (s *storageYDB) DeleteFilesystemQuota(
	ctx context.Context,
	filesystemID string,
	quotaID string,
	taskID string,
	deletingAt time.Time,
) (*FilesystemQuotaMeta, error) {

	var quota *FilesystemQuotaMeta

	err := s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			var err error
			quota, err = s.deleteFilesystemQuota(
				ctx,
				session,
				filesystemID,
				quotaID,
				taskID,
				deletingAt,
			)
			return err
		},
	)
	return quota, err
}

func (s *storageYDB) FilesystemQuotaDeleted(
	ctx context.Context,
	filesystemID string,
	quotaID string,
	deletedAt time.Time,
) error {

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.filesystemQuotaDeleted(ctx, session, filesystemID, quotaID, deletedAt)
		},
	)
}

func (s *storageYDB) ClearDeletedFilesystemQuotas(
	ctx context.Context,
	deletedBefore time.Time,
	limit int,
) error {

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.clearDeletedFilesystemQuotas(ctx, session, deletedBefore, limit)
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func deletedFilesystemQuotasTableDescription() persistence.CreateTableDescription {
	return persistence.NewCreateTableDescription(
		persistence.WithColumn("deleted_at", persistence.Optional(persistence.TypeTimestamp)),
		persistence.WithColumn("filesystem_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithColumn("quota_id", persistence.Optional(persistence.TypeUTF8)),
		persistence.WithPrimaryKeyColumn("deleted_at", "filesystem_id", "quota_id"),
	)
}
