package backup

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type SnapshotLister interface {
	ListSnapshots(context.Context) ([]*protos.RestoreSnapshotDataRequest, error)
}

// Lists metadata keys only. The child task reads and validates each backup.
func (s *S3) ListSnapshots(
	ctx context.Context,
) ([]*protos.RestoreSnapshotDataRequest, error) {

	return s.listMetadata(ctx, []string{"snapshots/", "images/"})
}

func (s *S3) listMetadata(
	ctx context.Context,
	prefixes []string,
) ([]*protos.RestoreSnapshotDataRequest, error) {

	var snapshots []*protos.RestoreSnapshotDataRequest
	for _, prefix := range prefixes {
		token := ""
		for {
			keys, nextToken, err := s.s3.ListObjectKeys(
				ctx,
				s.bucket,
				s.Key(prefix),
				token,
			)
			if err != nil {
				return nil, err
			}

			for _, key := range keys {
				if !strings.HasPrefix(key, s.Key(prefix)) {
					return nil, errors.NewNonRetriableErrorf(
						"backup listing escaped prefix %q",
						s.Key(prefix),
					)
				}

				if s.keyPrefix != "" {
					key = strings.TrimPrefix(key, s.keyPrefix+"/")
				}

				snapshot := snapshotFromMetadataKey(key)
				if snapshot != nil {
					snapshots = append(snapshots, snapshot)
				} else if strings.HasSuffix(key, "/meta.json") {
					logging.Warn(ctx, "invalid backup metadata key %q", key)
				}
			}

			if nextToken == "" {
				break
			}

			token = nextToken
		}
	}

	return snapshots, nil
}

func snapshotFromMetadataKey(
	key string,
) *protos.RestoreSnapshotDataRequest {

	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 4 && parts[0] == "snapshots" &&
		parts[1] != "" && parts[2] != "" && parts[3] == "meta.json":
		return &protos.RestoreSnapshotDataRequest{
			DiskId:     parts[1],
			SnapshotId: parts[2],
			Kind:       protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT,
		}
	case len(parts) == 3 && parts[0] == "images" &&
		parts[1] != "" && parts[2] == "meta.json":
		return &protos.RestoreSnapshotDataRequest{
			SnapshotId: parts[1],
			Kind:       protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
		}
	}

	return nil
}

////////////////////////////////////////////////////////////////////////////////

type ImageMetadataReader interface {
	ObjectReader
	ListImageMetadata(context.Context) ([]string, error)
}

type SnapshotMetadataReader interface {
	ObjectReader
	ListSnapshotMetadata(context.Context) ([]resources.SnapshotBackupID, error)
}

func (s *S3) ListImageMetadata(ctx context.Context) ([]string, error) {
	entries, err := s.listMetadata(ctx, []string{"images/"})
	if err != nil {
		return nil, err
	}

	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.SnapshotId)
	}

	return ids, nil
}

func (s *S3) ListSnapshotMetadata(
	ctx context.Context,
) ([]resources.SnapshotBackupID, error) {

	entries, err := s.listMetadata(ctx, []string{"snapshots/"})
	if err != nil {
		return nil, err
	}

	ids := make([]resources.SnapshotBackupID, 0, len(entries))
	for _, entry := range entries {
		ids = append(
			ids,
			resources.SnapshotBackupID{
				SnapshotID: entry.SnapshotId,
				DiskID:     entry.DiskId,
			},
		)
	}

	return ids, nil
}

// List one page of chunk IDs from the immutable backup inventory.
func (s *S3) ListChunks(
	ctx context.Context,
	token string,
) ([]string, string, error) {

	prefix := s.Key("chunks/")
	keys, next, err := s.s3.ListObjectKeys(
		ctx, s.bucket, prefix, token,
	)
	if err != nil {
		return nil, "", err
	}

	ids := make([]string, 0, len(keys))
	for _, key := range keys {
		if !strings.HasPrefix(key, prefix) || len(key) == len(prefix) {
			return nil, "", errors.NewNonRetriableErrorf(
				"invalid backup chunk key %q", key,
			)
		}

		ids = append(ids, strings.TrimPrefix(key, prefix))
	}

	return ids, next, nil
}
