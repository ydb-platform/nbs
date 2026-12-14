package resources

import (
	"context"
	"fmt"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) RestoreImagesMetadata(
	ctx context.Context,
	metadata []ImageMeta,
) error {

	if len(metadata) == 0 {
		return nil
	}

	values := make([]persistence.Value, 0, len(metadata))
	for _, meta := range metadata {
		if meta.ID == "" || !meta.Ready || !meta.BackupCompleted {
			return errors.NewNonRetriableErrorf(
				"restoring image requires completed backup metadata and an id",
			)
		}

		mode, keyHash, err := GetEncryptionModeAndKeyHash(meta.Encryption)
		if err != nil {
			return err
		}

		state := imageState{
			id:                meta.ID,
			folderID:          meta.FolderID,
			srcDiskID:         meta.SrcDiskID,
			srcImageID:        meta.SrcImageID,
			srcSnapshotID:     meta.SrcSnapshotID,
			checkpointID:      meta.CheckpointID,
			createTaskID:      meta.CreateTaskID,
			creatingAt:        meta.CreatingAt,
			createdBy:         meta.CreatedBy,
			useDataplaneTasks: true,
			size:              meta.Size,
			storageSize:       meta.StorageSize,
			encryptionMode:    uint32(mode),
			encryptionKeyHash: keyHash,
			backupCompleted:   true,
			status:            imageStatusReady,
		}

		values = append(values, state.structValue())
	}

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			_, err := session.ExecuteRW(
				ctx,
				fmt.Sprintf(
					`
				--!syntax_v1
				pragma TablePathPrefix = "%v";
				declare $states as List<%v>;

				upsert into images
				select * from AS_TABLE($states)
			`,
					s.imagesPath,
					imageStateStructTypeString(),
				),
				persistence.ValueParam(
					"$states",
					persistence.ListValue(values...),
				),
			)
			return err
		},
	)
}

func (s *storageYDB) ListImageIDs(ctx context.Context) ([]string, error) {
	var ids []string
	err := s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			var err error
			ids, err = listResourceIDs(ctx, session, s.imagesPath, "images")
			return err
		},
	)
	return ids, err
}
