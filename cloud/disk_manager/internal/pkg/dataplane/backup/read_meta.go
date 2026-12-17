package backup

import (
	"context"
	"encoding/json"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

////////////////////////////////////////////////////////////////////////////////

// Reads only the completion metadata, without loading the chunk map or data.
func ReadImageMeta(
	ctx context.Context,
	reader ObjectReader,
	imageID string,
) (ImageMeta, error) {

	var meta ImageMeta
	if imageID == "" {
		return meta, errors.NewNonRetriableErrorf("image id is empty")
	}

	err := readMeta(ctx, reader, ImageMetaKey(imageID), &meta)
	if err != nil {
		return meta, err
	}

	if meta.ID != imageID {
		return meta, errors.NewNonRetriableErrorf(
			"backup of image %v has id %q",
			imageID,
			meta.ID,
		)
	}

	return meta, nil
}

func ReadSnapshotMeta(
	ctx context.Context,
	reader ObjectReader,
	diskID string,
	snapshotID string,
) (SnapshotMeta, error) {

	var meta SnapshotMeta
	if diskID == "" || snapshotID == "" {
		return meta, errors.NewNonRetriableErrorf(
			"disk id and snapshot id are required",
		)
	}

	err := readMeta(
		ctx,
		reader,
		SnapshotMetaKey(diskID, snapshotID),
		&meta,
	)
	if err != nil {
		return meta, err
	}

	if meta.ID != snapshotID || meta.DiskID != diskID {
		return meta, errors.NewNonRetriableErrorf(
			"backup of snapshot %v on disk %v has "+
				"snapshot id %q and disk id %q",
			snapshotID,
			diskID,
			meta.ID,
			meta.DiskID,
		)
	}

	return meta, nil
}

func readMeta(
	ctx context.Context,
	reader ObjectReader,
	key string,
	meta interface{},
) error {

	object, err := reader.GetObject(ctx, key)
	if err != nil {
		return err
	}

	if err := json.Unmarshal(object.Data, meta); err != nil {
		return errors.NewNonRetriableErrorf(
			"failed to parse backup metadata %v: %v",
			key,
			err,
		)
	}

	return nil
}
