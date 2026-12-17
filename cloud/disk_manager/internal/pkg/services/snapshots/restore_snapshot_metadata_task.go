package snapshots

import (
	"context"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/snapshots/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type restoreSnapshotMetadataTask struct {
	storage     resources.Storage
	backupS3s   []backup.SnapshotMetadataReader
	request     *protos.RestoreSnapshotMetadataRequest
	workerCount int
	batchSize   int
}

func (t *restoreSnapshotMetadataTask) Save() ([]byte, error) {
	return nil, nil
}

func (t *restoreSnapshotMetadataTask) Load(request, _ []byte) error {
	t.request = &protos.RestoreSnapshotMetadataRequest{}
	return proto.Unmarshal(request, t.request)
}

func (t *restoreSnapshotMetadataTask) Run(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	existingIDs, err := t.storage.ListSnapshotIDs(ctx)
	if err != nil {
		return err
	}

	existing := make(map[string]struct{}, len(existingIDs))
	for _, id := range existingIDs {
		existing[id] = struct{}{}
	}

	diskIDs := make(map[string]string)
	snapshotIDs := make(map[string]struct{})
	var diff []string
	for _, reader := range t.backupS3s {
		ids, err := reader.ListSnapshotMetadata(ctx)
		if err != nil {
			return err
		}

		for _, id := range ids {
			snapshotIDs[id.SnapshotID] = struct{}{}
			if _, found := existing[id.SnapshotID]; found {
				continue
			}

			if _, found := diskIDs[id.SnapshotID]; found {
				continue
			}

			diskIDs[id.SnapshotID] = id.DiskID
			diff = append(diff, id.SnapshotID)
		}
	}

	logging.Info(
		ctx,
		"Found %v snapshots in backup S3; restoring only %v snapshots "+
			"because all others are already present in the YDB database",
		len(snapshotIDs),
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
		) (resources.SnapshotMeta, error) {

			diskID, ok := diskIDs[id]
			if !ok {
				return resources.SnapshotMeta{}, errors.NewNonRetriableErrorf(
					"disk id not found for snapshot %v",
					id,
				)
			}

			meta, err := backup.ReadSnapshotMetaFromBackups(
				ctx,
				t.backupS3s,
				diskID,
				id,
			)
			return meta.ToSnapshotMeta(), err
		},
		t.storage.RestoreSnapshotsMetadata,
	)
}

func (t *restoreSnapshotMetadataTask) Cancel(
	ctx context.Context,
	execCtx tasks.ExecutionContext,
) error {

	// A committed metadata restoration is not rolled back on cancellation.
	return nil
}

func (t *restoreSnapshotMetadataTask) GetMetadata(
	ctx context.Context,
) (proto.Message, error) {

	return &empty.Empty{}, nil
}

func (t *restoreSnapshotMetadataTask) GetResponse() proto.Message {
	return &empty.Empty{}
}
