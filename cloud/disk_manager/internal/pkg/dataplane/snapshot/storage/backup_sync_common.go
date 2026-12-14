package storage

import (
	"context"
	"fmt"
	"strings"

	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"

	"github.com/golang/protobuf/proto"
	ydb_table "github.com/ydb-platform/ydb-go-sdk/v3/table"
)

// Phases are durable. Do not reorder: old task executions must never replay
// absolute refcounts or chunk maps after snapshot publication has started.
const (
	SyncCreateTables uint32 = iota
	SyncCopyChunks
	SyncRestoreMetadata
	SyncFinalizeReferences
	SyncImportChunks
	SyncImportMaps
	SyncImportSnapshots
	SyncDisableFallback
	SyncReleaseDeletions
	SyncDropTables
	SyncDone
)

const temporaryChunkBlobsTableName = "chunk_blobs"

// BackupSyncStorage owns recovery bookkeeping in the snapshot database. The
// source backup is immutable and its chunk IDs are disjoint from new snapshots.
// This operation does not delete any backup S3 objects.
type BackupSyncStorage struct {
	ownerTaskID           string
	temporaryTablesFolder string
	config                *snapshot_config.SnapshotConfig
	registry              metrics.Registry
	db                    *persistence.YDBClient
	s3                    *persistence.S3Client
}

func NewBackupSyncStorage(
	config *snapshot_config.SnapshotConfig,
	registry metrics.Registry,
	db *persistence.YDBClient,
	s3 *persistence.S3Client,
	temporaryTablesFolder string,
) *BackupSyncStorage {

	if temporaryTablesFolder == "" {
		temporaryTablesFolder = config.GetStorageFolder() +
			"/backup_sync_temporary"
	}

	configCopy := proto.Clone(config).(*snapshot_config.SnapshotConfig)
	return &BackupSyncStorage{
		temporaryTablesFolder: temporaryTablesFolder,
		config:                configCopy,
		registry:              registry,
		db:                    db,
		s3:                    s3,
	}
}

func (s *BackupSyncStorage) temporaryConfig(
	recoveryID string,
) *snapshot_config.SnapshotConfig {

	config := proto.Clone(s.config).(*snapshot_config.SnapshotConfig)
	config.StorageFolder = proto.String(
		s.temporaryTablesFolder + "/" + recoveryID,
	)
	config.ChunkBlobsTableName = proto.String(temporaryChunkBlobsTableName)

	return config
}

// Recovery IDs are appended to the temporary-table folder and the resulting
// paths are used in SQL queries. Restrict them to one nonempty path component
// so an ID cannot introduce a directory separator, traversal, or SQL quoting.
func validateRecoveryID(recoveryID string) error {
	if recoveryID == "" || strings.IndexFunc(recoveryID, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
			r >= '0' && r <= '9' || r == '-' || r == '_')
	}) != -1 {
		return errors.NewNonRetriableErrorf(
			"recovery ID must be a nonempty path component",
		)
	}

	return nil
}

func (s *BackupSyncStorage) TemporaryStorage(
	recoveryID string,
) (Storage, error) {

	if err := validateRecoveryID(recoveryID); err != nil {
		return nil, err
	}

	temporary, err := NewStorage(
		s.temporaryConfig(recoveryID), s.registry, s.db, s.s3, false,
	)
	if err != nil {
		return nil, err
	}

	guarded := temporary.(*storageYDB)
	guarded.backupSyncStorage = s
	guarded.recoveryID = recoveryID
	return guarded, nil
}

func (s *BackupSyncStorage) snapshotTablesPath() string {
	return "/" + strings.TrimLeft(
		s.db.AbsolutePath(s.config.GetStorageFolder()),
		"/",
	)
}

func (s *BackupSyncStorage) temporaryTablesPath(recoveryID string) string {
	return "/" + strings.TrimLeft(
		s.db.AbsolutePath(s.temporaryConfig(recoveryID).GetStorageFolder()),
		"/",
	)
}

func (s *BackupSyncStorage) transaction(
	ctx context.Context,
	f func(*persistence.Transaction) error,
) error {

	return s.db.Execute(ctx, func(
		ctx context.Context,
		session *persistence.Session,
	) error {

		tx, err := session.BeginRWTransaction(ctx)
		if err != nil {
			return err
		}

		defer tx.Rollback(ctx)
		if err = f(tx); err != nil {
			return err
		}

		return tx.Commit(ctx)
	})
}

func syncExec(
	ctx context.Context,
	tx *persistence.Transaction,
	query string,
	params ...ydb_table.ParameterOption,
) error {

	res, err := tx.Execute(ctx, query, params...)
	if err != nil {
		return err
	}

	return res.Close()
}

// Bind coordinator transactions to their task without changing the shared
// storage used by metadata children, which check the recovery ID and phase.
func (s *BackupSyncStorage) WithOwnerTaskID(
	ownerTaskID string,
) *BackupSyncStorage {

	owned := *s
	owned.ownerTaskID = ownerTaskID
	return &owned
}

type recoveryControl struct {
	recoveryID  string
	ownerTaskID string
	phase       uint32
}

func (s *BackupSyncStorage) readRecovery(
	ctx context.Context,
	tx *persistence.Transaction,
) (recoveryControl, error) {

	var recovery recoveryControl
	res, err := tx.Execute(
		ctx,
		fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";

			select recovery_id, owner, phase
			from backup_sync
			where id = 0ul;
		`,
			s.snapshotTablesPath(),
		),
	)
	if err != nil {
		return recovery, err
	}

	if res.NextResultSet(ctx) && res.NextRow() {
		err = res.ScanNamed(
			persistence.OptionalWithDefault("recovery_id", &recovery.recoveryID),
			persistence.OptionalWithDefault("owner", &recovery.ownerTaskID),
			persistence.OptionalWithDefault("phase", &recovery.phase),
		)
	}

	if err == nil {
		err = res.Err()
	}

	if closeErr := res.Close(); err == nil {
		err = closeErr
	}

	return recovery, err
}

func (s *BackupSyncStorage) checkRecoveryPhase(
	ctx context.Context,
	tx *persistence.Transaction,
	recoveryID string,
	phase uint32,
) error {

	recovery, err := s.readRecovery(ctx, tx)
	if err != nil {
		return err
	}

	if recovery.recoveryID != recoveryID || recovery.phase != phase ||
		(s.ownerTaskID != "" && recovery.ownerTaskID != s.ownerTaskID) {

		return errors.NewNonRetriableErrorf(
			"recovery %s phase %d is no longer active (owner %s, phase %d)",
			recoveryID,
			phase,
			recovery.ownerTaskID,
			recovery.phase,
		)
	}

	return nil
}

// Return the stable recovery ID and phase. Explicit continuation transfers
// ownership without resetting temporary tables or restoring old task state.
func (s *BackupSyncStorage) AcquireRecovery(
	ctx context.Context,
	ownerTaskID string,
	continueRecovery bool,
) (string, uint32, error) {

	if err := validateRecoveryID(ownerTaskID); err != nil {
		return "", 0, err
	}

	if err := schema.CreateBackupSyncControl(
		ctx,
		s.config.GetStorageFolder(),
		s.db,
	); err != nil {
		return "", 0, err
	}

	var recoveryID string
	var phase uint32
	err := s.transaction(ctx, func(tx *persistence.Transaction) error {
		recovery, err := s.readRecovery(ctx, tx)
		if err != nil {
			return err
		}

		if recovery.ownerTaskID == ownerTaskID {
			recoveryID, phase = recovery.recoveryID, recovery.phase
			return nil
		}

		if continueRecovery {
			if recovery.recoveryID == "" || recovery.phase == SyncDone {
				return errors.NewNonRetriableErrorf(
					"there is no unfinished recovery to continue",
				)
			}

			// Earlier phases can leave Creating snapshots owned by old child
			// tasks. New children cannot resume those incomplete restorations.
			if recovery.phase < SyncImportChunks {
				return errors.NewNonRetriableErrorf(
					"cannot continue recovery at phase %d: continuation requires "+
						"SyncImportChunks or a later phase",
					recovery.phase,
				)
			}

			recoveryID, phase = recovery.recoveryID, recovery.phase
			return syncExec(
				ctx,
				tx,
				fmt.Sprintf(`
					--!syntax_v1
					pragma TablePathPrefix = "%s";
					declare $owner as Utf8;

					upsert into backup_sync (id, owner)
					values (0ul, $owner);
				`,
					s.snapshotTablesPath(),
				),
				persistence.ValueParam(
					"$owner",
					persistence.UTF8Value(ownerTaskID),
				),
			)
		}

		if recovery.recoveryID != "" && recovery.phase != SyncDone {
			return errors.NewNonRetriableErrorf(
				"backup recovery already owned by task %s",
				recovery.ownerTaskID,
			)
		}

		recoveryID, phase = ownerTaskID, SyncCreateTables

		res, err := tx.Execute(
			ctx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";

				select use_backup_s3_fallback
				from config
				where id = 0ul;
			`,
				s.snapshotTablesPath(),
			),
		)
		if err != nil {
			return err
		}

		var useBackupS3Fallback bool
		if res.NextResultSet(ctx) && res.NextRow() {
			err = res.ScanNamed(
				persistence.OptionalWithDefault(
					"use_backup_s3_fallback",
					&useBackupS3Fallback,
				),
			)
		}

		if err == nil {
			err = res.Err()
		}

		if closeErr := res.Close(); err == nil {
			err = closeErr
		}

		if err != nil {
			return err
		}

		if !useBackupS3Fallback {
			return errors.NewNonRetriableErrorf(
				"backup S3 fallback must be enabled",
			)
		}

		return syncExec(
			ctx,
			tx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";
				declare $id as Utf8;

				upsert into backup_sync (id, recovery_id, owner, phase)
				values (0ul, $id, $id, 0u);
			`,
				s.snapshotTablesPath(),
			),
			persistence.ValueParam("$id", persistence.UTF8Value(recoveryID)),
		)
	})
	return recoveryID, phase, err
}

func (s *BackupSyncStorage) CompleteRecoveryPhase(
	ctx context.Context,
	recoveryID string,
	phase uint32,
) error {

	return s.transaction(ctx, func(tx *persistence.Transaction) error {
		recovery, err := s.readRecovery(ctx, tx)
		if err != nil {
			return err
		}

		if recovery.recoveryID == recoveryID && recovery.phase == phase+1 &&
			(s.ownerTaskID == "" || recovery.ownerTaskID == s.ownerTaskID) {
			return nil
		}

		if err := s.checkRecoveryPhase(ctx, tx, recoveryID, phase); err != nil {
			return err
		}

		return syncExec(
			ctx,
			tx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";

				upsert into backup_sync (id, phase)
				values (0ul, %du);
			`,
				s.snapshotTablesPath(),
				phase+1,
			),
		)
	})
}

func (s *BackupSyncStorage) CreateTemporaryTables(
	ctx context.Context,
	recoveryID string,
) error {

	return schema.CreateBackupSyncTables(
		ctx, s.temporaryConfig(recoveryID), s.db,
	)
}

func (s *BackupSyncStorage) DropTemporaryTables(
	ctx context.Context,
	recoveryID string,
) error {

	folder := s.temporaryConfig(recoveryID).GetStorageFolder()
	for _, name := range []string{
		"snapshots",
		"chunk_map",
		temporaryChunkBlobsTableName,
	} {
		if err := s.db.DropTable(ctx, folder, name); err != nil {
			return err
		}
	}

	return nil
}
