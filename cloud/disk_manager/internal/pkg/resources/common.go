package resources

import (
	"context"
	"fmt"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type storageYDB struct {
	db                              *persistence.YDBClient
	disksPath                       string
	imagesPath                      string
	snapshotsPath                   string
	filesystemsPath                 string
	filesystemSnapshotsPath         string
	placementGroupsPath             string
	endedMigrationExpirationTimeout time.Duration
	backupEnabled                   bool
	backupFolderIDs                 map[string]bool
}

// A folder ID in SnapshotStorageBackupConfig.FolderIds that stands for all
// folders.
const backupAllFolders = "*"

// Reports whether new snapshots and images of the folder are backed up: they
// are queued for backup when they become ready.
func (s *storageYDB) backupEnabledForFolder(folderID string) bool {
	if !s.backupEnabled {
		return false
	}

	return s.backupFolderIDs[backupAllFolders] || s.backupFolderIDs[folderID]
}

////////////////////////////////////////////////////////////////////////////////

func NewStorage(
	disksFolder string,
	imagesFolder string,
	snapshotsFolder string,
	filesystemsFolder string,
	filesystemSnapshotsFolder string,
	placementGroupsPath string,
	db *persistence.YDBClient,
	endedMigrationExpirationTimeout time.Duration,
	backupEnabled bool,
	backupFolderIDs []string,
) (Storage, error) {

	folderIDs := make(map[string]bool, len(backupFolderIDs))
	for _, folderID := range backupFolderIDs {
		folderIDs[folderID] = true
	}

	return &storageYDB{
		db:              db,
		disksPath:       db.AbsolutePath(disksFolder),
		imagesPath:      db.AbsolutePath(imagesFolder),
		snapshotsPath:   db.AbsolutePath(snapshotsFolder),
		filesystemsPath: db.AbsolutePath(filesystemsFolder),
		filesystemSnapshotsPath: db.AbsolutePath(
			filesystemSnapshotsFolder,
		),
		placementGroupsPath:             db.AbsolutePath(placementGroupsPath),
		endedMigrationExpirationTimeout: endedMigrationExpirationTimeout,
		backupEnabled:                   backupEnabled,
		backupFolderIDs:                 folderIDs,
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

func CreateYDBTables(
	ctx context.Context,
	disksFolder string,
	imagesFolder string,
	snapshotsFolder string,
	filesystemsFolder string,
	filesystemSnapshotsFolder string,
	placementGroupsFolder string,
	db *persistence.YDBClient,
	dropUnusedColumns bool,
	backupEnabled bool,
) error {

	err := createDisksYDBTables(ctx, disksFolder, db, dropUnusedColumns)
	if err != nil {
		return err
	}

	err = createImagesYDBTables(
		ctx,
		imagesFolder,
		db,
		dropUnusedColumns,
		backupEnabled,
	)
	if err != nil {
		return err
	}

	err = createSnapshotsYDBTables(
		ctx,
		snapshotsFolder,
		db,
		dropUnusedColumns,
		backupEnabled,
	)
	if err != nil {
		return err
	}

	if filesystemsFolder != "" {
		err = createFilesystemsYDBTables(
			ctx,
			filesystemsFolder,
			db,
			dropUnusedColumns,
		)
		if err != nil {
			return err
		}
	}

	if filesystemSnapshotsFolder != "" {
		err = createFilesystemSnapshotsYDBTables(
			ctx,
			filesystemSnapshotsFolder,
			db,
			dropUnusedColumns,
		)
		if err != nil {
			return err
		}
	}

	return createPlacementGroupsYDBTables(
		ctx,
		placementGroupsFolder,
		db,
		dropUnusedColumns,
	)
}

func DropYDBTables(
	ctx context.Context,
	disksFolder string,
	imagesFolder string,
	snapshotsFolder string,
	filesystemsFolder string,
	placementGroupsFolder string,
	db *persistence.YDBClient,
	backupEnabled bool,
) error {

	err := dropDisksYDBTables(ctx, disksFolder, db)
	if err != nil {
		return err
	}

	err = dropImagesYDBTables(ctx, imagesFolder, db, backupEnabled)
	if err != nil {
		return err
	}

	err = dropSnapshotsYDBTables(ctx, snapshotsFolder, db, backupEnabled)
	if err != nil {
		return err
	}

	if filesystemsFolder != "" {
		err = dropFilesystemsYDBTables(ctx, filesystemsFolder, db)
		if err != nil {
			return err
		}
	}

	err = dropPlacementGroupsYDBTables(ctx, placementGroupsFolder, db)
	if err != nil {
		return err
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

func listResources(
	ctx context.Context,
	session *persistence.Session,
	tablesPath string,
	tableName string,
	folderID string,
	creatingBefore time.Time,
) ([]string, error) {

	var (
		res persistence.Result
		err error
	)
	if len(folderID) == 0 {
		res, err = session.StreamExecuteRO(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $creating_before as Timestamp;

			select id from %v
			where creating_at < $creating_before
		`, tablesPath, tableName),
			persistence.ValueParam("$creating_before", persistence.TimestampValue(creatingBefore)),
		)
	} else {
		res, err = session.StreamExecuteRO(ctx, fmt.Sprintf(`
			--!syntax_v1
			pragma TablePathPrefix = "%v";
			declare $folder_id as Utf8;
			declare $creating_before as Timestamp;

			select id
			from %v
			where folder_id = $folder_id and creating_at < $creating_before
		`, tablesPath, tableName),
			persistence.ValueParam("$folder_id", persistence.UTF8Value(folderID)),
			persistence.ValueParam("$creating_before", persistence.TimestampValue(creatingBefore)),
		)
	}
	if err != nil {
		return nil, err
	}
	defer res.Close()

	var ids []string

	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var id string
			err = res.ScanNamed(
				persistence.OptionalWithDefault("id", &id),
			)
			if err != nil {
				return nil, err
			}

			ids = append(ids, id)
		}
	}

	// NOTE: always check stream query result after iteration.
	err = res.Err()
	if err != nil {
		return nil, errors.NewRetriableError(err)
	}

	return ids, nil
}

////////////////////////////////////////////////////////////////////////////////

func GetEncryptionModeAndKeyHash(
	desc *types.EncryptionDesc,
) (types.EncryptionMode, []byte, error) {

	if desc == nil ||
		desc.Mode == types.EncryptionMode_NO_ENCRYPTION ||
		// Images/snapshots created from disks with root KMS encryption
		// are not encrypted.
		desc.Mode == types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY {
		return types.EncryptionMode_NO_ENCRYPTION, nil, nil
	}

	var keyHash []byte
	if key, ok := desc.Key.(*types.EncryptionDesc_KeyHash); ok {
		keyHash = key.KeyHash
	} else if desc.Key != nil {
		return 0, nil, errors.NewNonRetriableErrorf(
			"unknown key %s",
			desc.Key,
		)
	}

	return desc.Mode, keyHash, nil
}

// Unlike ListImages/ListSnapshots, restore discovery has no time or folder
// filter: even rows with missing creation timestamps must be preserved.
func listResourceIDs(
	ctx context.Context,
	session *persistence.Session,
	folder string,
	table string,
) ([]string, error) {

	var ids []string
	res, err := session.StreamExecuteRO(ctx, fmt.Sprintf(`
 --!syntax_v1
 pragma TablePathPrefix = "%v";
 select id from %v;
 `, folder, table))
	if err != nil {
		return nil, err
	}
	defer res.Close()
	for res.NextResultSet(ctx) {
		for res.NextRow() {
			var id string
			if err := res.ScanNamed(persistence.OptionalWithDefault("id", &id)); err != nil {
				return nil, err
			}

			ids = append(ids, id)
		}
	}

	if err := res.Err(); err != nil {
		return nil, errors.NewRetriableError(err)
	}

	return ids, nil
}
