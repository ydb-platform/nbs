package backup

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func ReadImageMetaFromBackups(
	ctx context.Context,
	readers []ImageMetadataReader,
	id string,
) (ImageMeta, error) {

	for index, reader := range readers {
		meta, err := ReadImageMeta(ctx, reader, id)
		if err == nil {
			return meta, nil
		}

		logging.Warn(
			ctx,
			"failed to read image %v from backup %v: %v",
			id,
			index,
			err,
		)
	}

	return ImageMeta{}, errors.NewRetriableErrorf(
		"no readable backup metadata for image %v",
		id,
	)
}

func ReadSnapshotMetaFromBackups(
	ctx context.Context,
	readers []SnapshotMetadataReader,
	diskID string,
	id string,
) (SnapshotMeta, error) {

	for index, reader := range readers {
		meta, err := ReadSnapshotMeta(ctx, reader, diskID, id)
		if err == nil {
			return meta, nil
		}

		logging.Warn(
			ctx,
			"failed to read snapshot %v from backup %v: %v",
			id,
			index,
			err,
		)
	}

	return SnapshotMeta{}, errors.NewRetriableErrorf(
		"no readable backup metadata for snapshot %v",
		id,
	)
}
