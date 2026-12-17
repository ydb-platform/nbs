package dataplane

import (
	"context"
	"os"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

type recoveryBackup interface {
	backup.ObjectReader
	backup.SnapshotLister
	backup.ChunkMetadataReader
	ListChunks(context.Context, string) ([]string, string, error)
}

type recoveryBackupFactory func(
	*backup_config.ReadOnlySnapshotStorageBackupConfig,
) (recoveryBackup, error)

func validateRecoveryBackup(
	config *backup_config.ReadOnlySnapshotStorageBackupConfig,
) error {

	if config == nil || config.GetS3Config() == nil ||
		config.GetS3Config().GetEndpoint() == "" ||
		config.GetS3Config().GetRegion() == "" ||
		config.GetS3Bucket() == "" {

		return errors.NewNonRetriableErrorf(
			"backup source must specify endpoint, region and bucket",
		)
	}

	if (config.GetKekFile() == "") != (config.GetKekId() == "") {
		return errors.NewNonRetriableErrorf("set kek file and kek id together")
	}

	return nil
}

// Source descriptions travel with task requests. Credentials and KEK bytes
// remain in worker-local files or the service credential provider.
func NewRecoveryBackupFactory(
	registry metrics.Registry,
	credentials auth.Credentials,
) recoveryBackupFactory {

	return func(
		config *backup_config.ReadOnlySnapshotStorageBackupConfig,
	) (recoveryBackup, error) {

		if err := validateRecoveryBackup(config); err != nil {
			return nil, err
		}

		client, err := persistence.NewS3ClientFromConfig(
			config.GetS3Config(), registry, nil, credentials,
		)
		if err != nil {
			return nil, err
		}

		var kek []byte
		if config.GetKekFile() != "" {
			kek, err = os.ReadFile(config.GetKekFile())
			if err != nil {
				return nil, errors.NewNonRetriableError(err)
			}
		}

		return backup.NewS3(
			client,
			config.GetS3Bucket(),
			config.GetS3KeyPrefix(),
			config.GetKekId(),
			kek,
			0, // Recovery does not upload anything to backup S3.
			registry,
		)
	}
}

func readRecoveryChunkMetadata(
	ctx context.Context,
	sources []recoveryBackup,
	chunkID string,
) (chunks.ChunkBlob, error) {

	allNonRetriable := true
	for _, source := range sources {
		metadata, err := source.GetChunkMetadata(ctx, chunkID)
		if err == nil {
			return metadata, nil
		}

		if ctx.Err() != nil {
			return chunks.ChunkBlob{}, ctx.Err()
		}

		allNonRetriable = allNonRetriable && errors.Is(
			err, errors.NewEmptyNonRetriableError(),
		)
	}

	if allNonRetriable {
		return chunks.ChunkBlob{}, errors.NewNonRetriableErrorf(
			"chunk %s metadata is absent or invalid in all backup sources",
			chunkID,
		)
	}

	return chunks.ChunkBlob{}, errors.NewRetriableErrorf(
		"could not read chunk %s metadata from any backup source", chunkID,
	)
}
