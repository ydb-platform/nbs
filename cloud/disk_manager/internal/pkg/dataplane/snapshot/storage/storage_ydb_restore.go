package storage

import (
	"context"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) RestoreSnapshot(
	ctx context.Context,
	id, owner string,
	readMetadata func(context.Context) (SnapshotMeta, time.Time, error),
) (bool, error) {

	var shouldProceedRestoring bool
	err := s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			var err error
			shouldProceedRestoring, err = s.restoreSnapshot(ctx, session, id, owner, readMetadata)

			return err
		},
	)

	return shouldProceedRestoring, err
}

func (s *storageYDB) WriteRestoreChunkMap(
	ctx context.Context,
	id, owner string,
	chunks []string,
	batchSize int,
) error {

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.writeRestoreChunkMap(ctx, session, id, owner, chunks, batchSize)
		},
	)
}

func (s *storageYDB) SnapshotRestored(ctx context.Context, id, owner string) error {
	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.snapshotRestored(ctx, session, id, owner)
		},
	)
}

func (s *storageYDB) CancelRestore(
	ctx context.Context,
	id, owner string,
	batchSize int,
) error {

	return s.db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			return s.cancelRestore(ctx, session, id, owner, batchSize)
		},
	)
}

////////////////////////////////////////////////////////////////////////////////

func (s *storageYDB) FinalizeRestoreChunkBlobs(
	ctx context.Context,
	batchSize int,
	readMetadata func(context.Context, string) (chunks.ChunkBlob, error),
) error {

	if batchSize <= 0 {
		return errors.NewNonRetriableErrorf(
			"restore batch size must be positive",
		)
	}

	return s.db.Execute(ctx, func(
		ctx context.Context,
		session *persistence.Session,
	) error {

		return s.finalizeRestoreChunkBlobs(ctx, session, batchSize, readMetadata)
	})
}
