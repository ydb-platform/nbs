package backup

import (
	"context"
	"strings"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type resourceMetadataKey struct {
	DiskId     string
	SnapshotId string
}

func (s *S3) listResourceMetadata(
	ctx context.Context,
	prefixes []string,
) ([]*resourceMetadataKey, error) {

	var snapshots []*resourceMetadataKey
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

				snapshot := parseResourceMetadataKey(key)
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

func parseResourceMetadataKey(
	key string,
) *resourceMetadataKey {

	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 4 && parts[0] == "snapshots" &&
		parts[1] != "" && parts[2] != "" && parts[3] == "meta.json":
		return &resourceMetadataKey{
			DiskId:     parts[1],
			SnapshotId: parts[2],
		}
	case len(parts) == 3 && parts[0] == "images" &&
		parts[1] != "" && parts[2] == "meta.json":
		return &resourceMetadataKey{
			SnapshotId: parts[1],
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
	entries, err := s.listResourceMetadata(ctx, []string{"images/"})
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

	entries, err := s.listResourceMetadata(ctx, []string{"snapshots/"})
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
