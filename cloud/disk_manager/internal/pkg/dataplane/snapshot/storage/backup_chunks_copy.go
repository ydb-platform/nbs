package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	snapshot_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/schema"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"

	"github.com/golang/protobuf/proto"
	ydb_table "github.com/ydb-platform/ydb-go-sdk/v3/table"
)

// Each copy task owns a separate inventory folder. Copying does not depend on
// snapshot metadata, fallback configuration or a database recovery phase.
type BackupChunksCopyStorage struct {
	config                *snapshot_config.SnapshotConfig
	db                    *persistence.YDBClient
	s3                    *persistence.S3Client
	temporaryTablesFolder string
}

func NewBackupChunksCopyStorage(
	config *snapshot_config.SnapshotConfig,
	db *persistence.YDBClient,
	s3 *persistence.S3Client,
	temporaryTablesFolder string,
) *BackupChunksCopyStorage {

	if temporaryTablesFolder == "" {
		temporaryTablesFolder = config.GetStorageFolder() + "/backup_chunks_copy"
	}

	return &BackupChunksCopyStorage{
		config: proto.Clone(config).(*snapshot_config.SnapshotConfig),
		db:     db, s3: s3, temporaryTablesFolder: temporaryTablesFolder,
	}
}

func validateCopyTaskID(copyTaskID string) error {
	if copyTaskID == "" || strings.IndexFunc(copyTaskID, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
			r >= '0' && r <= '9' || r == '-' || r == '_')
	}) != -1 {
		return errors.NewNonRetriableErrorf(
			"copy task ID must be a nonempty path component",
		)
	}

	return nil
}

func (s *BackupChunksCopyStorage) copyTablesFolder(copyTaskID string) string {
	return s.temporaryTablesFolder + "/" + copyTaskID
}

func (s *BackupChunksCopyStorage) copyTablesPath(copyTaskID string) string {
	return s.db.AbsolutePath(s.copyTablesFolder(copyTaskID))
}

func (s *BackupChunksCopyStorage) CreateTables(
	ctx context.Context,
	copyTaskID string,
) error {

	if err := validateCopyTaskID(copyTaskID); err != nil {
		return err
	}

	return schema.CreateBackupChunksCopyTables(
		ctx, s.copyTablesFolder(copyTaskID), s.db,
	)
}

func (s *BackupChunksCopyStorage) DropTables(
	ctx context.Context,
	copyTaskID string,
) error {

	if err := validateCopyTaskID(copyTaskID); err != nil {
		return err
	}

	for _, table := range []string{"copy_batches", "copy_inventory"} {
		if err := s.db.DropTable(
			ctx, s.copyTablesFolder(copyTaskID), table,
		); err != nil {
			return err
		}
	}

	return nil
}

func (s *BackupChunksCopyStorage) transaction(
	ctx context.Context,
	execute func(*persistence.Transaction) error,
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
		if err := execute(tx); err != nil {
			return err
		}

		return tx.Commit(ctx)
	})
}

func copyExec(
	ctx context.Context,
	tx *persistence.Transaction,
	query string,
	params ...ydb_table.ParameterOption,
) error {

	result, err := tx.Execute(ctx, query, params...)
	if err != nil {
		return err
	}

	return result.Close()
}

type CopyInventory struct {
	Token     string
	NextBatch uint64
	Complete  bool
}

type CopyBatch struct {
	ID     uint64
	Chunks []string
}

func (s *BackupChunksCopyStorage) GetCopyInventory(
	ctx context.Context,
	copyTaskID string,
) (CopyInventory, error) {

	var inventory CopyInventory
	err := s.transaction(ctx, func(tx *persistence.Transaction) error {
		var err error
		inventory, err = s.readCopyInventory(
			ctx,
			tx,
			copyTaskID,
		)
		return err
	})
	return inventory, err
}

// Inventory page and continuation token commit together. A stale listing page
// cannot overwrite newer inventory progress after an ambiguous commit.
func (s *BackupChunksCopyStorage) SaveCopyPage(
	ctx context.Context,
	copyTaskID string,
	before CopyInventory,
	chunks []string,
	token string,
	batchSize int,
) error {

	if batchSize <= 0 {
		return errors.NewNonRetriableErrorf("copy batch size must be positive")
	}

	return s.transaction(ctx, func(tx *persistence.Transaction) error {
		current, err := s.readCopyInventory(
			ctx,
			tx,
			copyTaskID,
		)
		if err != nil {
			return err
		}

		if current != before {
			return nil
		}

		for start := 0; start < len(chunks); start += batchSize {
			data, err := json.Marshal(
				chunks[start:min(start+batchSize, len(chunks))],
			)
			if err != nil {
				return err
			}

			err = copyExec(
				ctx,
				tx,
				fmt.Sprintf(`
					--!syntax_v1
					pragma TablePathPrefix = "%s";
					declare $chunks as Utf8;

					upsert into copy_batches (id, chunks)
					values (%dul, $chunks);
				`,
					s.copyTablesPath(copyTaskID),
					current.NextBatch,
				),
				persistence.ValueParam(
					"$chunks",
					persistence.UTF8Value(string(data)),
				),
			)
			if err != nil {
				return err
			}

			current.NextBatch++
		}

		current.Token, current.Complete = token, token == ""
		return s.writeCopyInventory(
			ctx,
			tx,
			copyTaskID,
			current,
		)
	})
}

func (s *BackupChunksCopyStorage) GetCopyBatchIDs(
	ctx context.Context,
	copyTaskID string,
	limit int,
) ([]uint64, error) {

	res, err := s.db.ExecuteRO(
		ctx,
		fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";

			select id
			from copy_batches
			order by id
			limit %d;
		`,
			s.copyTablesPath(copyTaskID),
			limit,
		),
	)
	if err != nil {
		return nil, err
	}

	defer res.Close()
	var batchIDs []uint64
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var batchID uint64
			if err = res.ScanNamed(
				persistence.OptionalWithDefault("id", &batchID),
			); err != nil {
				return nil, err
			}

			batchIDs = append(batchIDs, batchID)
		}
	}

	return batchIDs, res.Err()
}

func (s *BackupChunksCopyStorage) GetCopyBatch(
	ctx context.Context,
	copyTaskID string,
	batchID uint64,
) (CopyBatch, bool, error) {

	if err := validateCopyTaskID(copyTaskID); err != nil {
		return CopyBatch{}, false, err
	}

	batch := CopyBatch{ID: batchID}
	var completed bool
	err := s.transaction(ctx, func(tx *persistence.Transaction) error {
		batch = CopyBatch{ID: batchID}
		completed = false

		res, err := tx.Execute(
			ctx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";

				select chunks
				from copy_batches
				where id = %dul;
			`,
				s.copyTablesPath(copyTaskID),
				batchID,
			),
		)
		if err != nil {
			return err
		}

		defer res.Close()
		if !res.NextResultSet(ctx) || !res.NextRow() {
			if err := res.Err(); err != nil {
				return err
			}

			// The parent commits each batch before scheduling its worker.
			// A missing row on retry means that copying already completed.
			completed = true
			return nil
		}

		var data string
		if err = res.ScanNamed(
			persistence.OptionalWithDefault("chunks", &data),
		); err != nil {
			return err
		}

		if err = res.Err(); err != nil {
			return err
		}

		return json.Unmarshal([]byte(data), &batch.Chunks)
	})
	return batch, completed, err
}

func (s *BackupChunksCopyStorage) CompleteCopyBatch(
	ctx context.Context,
	copyTaskID string,
	batchID uint64,
) error {

	return s.transaction(ctx, func(tx *persistence.Transaction) error {
		return copyExec(
			ctx,
			tx,
			fmt.Sprintf(`
				--!syntax_v1
				pragma TablePathPrefix = "%s";

				delete from copy_batches
				where id = %dul;
			`,
				s.copyTablesPath(copyTaskID),
				batchID,
			),
		)
	})
}

// PutChunkObject does not create database references. The object has already
// been validated and stripped of the backup encryption envelope by the caller.
func (s *BackupChunksCopyStorage) PutChunkObject(
	ctx context.Context,
	chunkID string,
	object persistence.S3Object,
) error {

	if s.s3 == nil || s.config.GetS3Bucket() == "" {
		return errors.NewNonRetriableErrorf("normal S3 is not configured")
	}

	// Use the normal bucket default rather than backup archival storage.
	object.StorageClass = ""
	return s.s3.PutObject(
		ctx,
		s.config.GetS3Bucket(),
		fmt.Sprintf("%s/%s", s.config.GetChunkBlobsS3KeyPrefix(), chunkID),
		object,
	)
}

func (s *BackupChunksCopyStorage) readCopyInventory(
	ctx context.Context,
	tx *persistence.Transaction,
	copyTaskID string,
) (CopyInventory, error) {

	var inventory CopyInventory
	res, err := tx.Execute(
		ctx,
		fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";

			select token, next_batch, complete
			from copy_inventory
			where id = 0ul;
		`,
			s.copyTablesPath(copyTaskID),
		),
	)
	if err != nil {
		return inventory, err
	}

	defer res.Close()
	if res.NextResultSet(ctx) && res.NextRow() {
		if err := res.ScanNamed(
			persistence.OptionalWithDefault("token", &inventory.Token),
			persistence.OptionalWithDefault("next_batch", &inventory.NextBatch),
			persistence.OptionalWithDefault("complete", &inventory.Complete),
		); err != nil {
			return inventory, err
		}
	}

	return inventory, res.Err()
}

func (s *BackupChunksCopyStorage) writeCopyInventory(
	ctx context.Context,
	tx *persistence.Transaction,
	copyTaskID string,
	inventory CopyInventory,
) error {

	return copyExec(
		ctx,
		tx,
		fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%s";
			declare $token as Utf8;

			upsert into copy_inventory (id, token, next_batch, complete)
			values (0ul, $token, %dul, %t);
		`,
			s.copyTablesPath(copyTaskID),
			inventory.NextBatch,
			inventory.Complete,
		),
		persistence.ValueParam(
			"$token",
			persistence.UTF8Value(inventory.Token),
		),
	)
}
