package images

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type restoreImageMetadataTask struct {
	storage     resources.Storage
	backupS3s   []backup.ImageMetadataReader
	request     *protos.RestoreImageMetadataRequest
	workerCount int
	batchSize   int
}

func (t *restoreImageMetadataTask) Save() ([]byte, error) {
	return nil, nil
}

func (t *restoreImageMetadataTask) Load(request, _ []byte) error {
	t.request = &protos.RestoreImageMetadataRequest{}
	return proto.Unmarshal(request, t.request)
}

func (t *restoreImageMetadataTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	existingIDs, err := t.storage.ListImageIDs(ctx)
	if err != nil {
		return err
	}

	seen := make(map[string]struct{}, len(existingIDs))
	for _, id := range existingIDs {
		seen[id] = struct{}{}
	}

	imageIDs := make(map[string]struct{})
	var diff []string
	for _, reader := range t.backupS3s {
		ids, err := reader.ListImageMetadata(ctx)
		if err != nil {
			return err
		}

		for _, id := range ids {
			imageIDs[id] = struct{}{}
			if _, found := seen[id]; found {
				continue
			}

			seen[id] = struct{}{}
			diff = append(diff, id)
		}
	}

	logging.Info(
		ctx,
		"Found %v images in backup S3; restoring only %v images "+
			"because all others are already present in the YDB database",
		len(imageIDs),
		len(diff),
	)

	return backup.RestoreMetadata(
		ctx,
		diff,
		t.workerCount,
		t.batchSize,
		func(
			ctx context.Context,
			id string,
		) (resources.ImageMeta, error) {

			meta, err := backup.ReadImageMetaFromBackups(ctx, t.backupS3s, id)
			return meta.ToImageMeta(), err
		},
		t.storage.RestoreImagesMetadata,
	)
}

func (t *restoreImageMetadataTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// A committed metadata restoration is not rolled back on cancellation.
	return nil
}

func (t *restoreImageMetadataTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *restoreImageMetadataTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
