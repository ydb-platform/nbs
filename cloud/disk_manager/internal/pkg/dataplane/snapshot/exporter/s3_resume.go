package exporter

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
)

// IsS3ExportPublished reports whether the destination holds the manifest of
// this export. An export can stop after it publishes the manifest and before
// it saves the completed state; the source is not needed to finish it then.
func IsS3ExportPublished(
	ctx context.Context,
	destination S3Destination,
	state *S3ExportState,
	maxRetries int,
) (bool, error) {

	// The manifest is published only after every part is confirmed.
	if !state.Initialized ||
		state.UploadedPartCount != state.Manifest.PartCount {

		return false, nil
	}

	if maxRetries != 0 {
		destination = retryingS3Destination{
			S3Destination: destination,
			maxRetries:    maxRetries,
		}
	}

	key := state.Prefix + "manifest.json"
	exists, err := destination.ObjectExists(ctx, state.Bucket, key)
	if err != nil || !exists {
		return false, err
	}

	data, err := destination.GetObjectWithLimit(
		ctx,
		state.Bucket,
		key,
		MaxS3ManifestSize,
	)
	if err != nil {
		return false, err
	}

	// A manifest of another export to the same prefix has another UUID.
	var published S3Manifest
	if json.Unmarshal(data, &published) != nil {
		return false, nil
	}

	return published.BackupUUID == state.Manifest.BackupUUID, nil
}

func validateS3ResumeState(
	manifest S3Manifest,
	snapshotID string,
	meta storage.SnapshotMeta,
	options S3ExportOptions,
	count uint32,
) error {

	decryption, _ := json.Marshal(options.DecryptionInfo)
	savedDecryption, _ := json.Marshal(manifest.DecryptionInfo)
	if manifest.FormatVersion != 1 ||
		manifest.Format != "partitioned-raw-image" ||
		manifest.SnapshotID != snapshotID || manifest.Size != meta.Size ||
		manifest.MaxPartSize != options.PartSize ||
		manifest.PartCount != count ||
		manifest.Compression != options.Compression ||
		manifest.BlockSize != options.BlockSize ||
		manifest.EncryptionMode != meta.Encryption.GetMode().String() ||
		!bytes.Equal(
			manifest.EncryptionKeyHash, meta.Encryption.GetKeyHash(),
		) ||
		!bytes.Equal(decryption, savedDecryption) {

		return fmt.Errorf(
			"source or export parameters changed since checkpoint",
		)
	}

	seen := make(map[uint32]bool, len(manifest.Parts))
	for _, part := range manifest.Parts {
		if part.Number == 0 || part.Number > count || seen[part.Number] {
			return fmt.Errorf("invalid checkpoint part number %v", part.Number)
		}

		seen[part.Number] = true
		start, end, err := partitionChunkRange(
			meta.ChunkCount,
			part.Number,
			count,
		)
		if err != nil {
			return err
		}

		length, err := partitionSize(meta.Size, start, end)
		if err != nil {
			return err
		}

		sum, err := hex.DecodeString(part.SHA256)
		if err != nil || len(sum) != 32 ||
			part.Key != s3PartKey(part.Number, options.Compression) ||
			part.Offset != uint64(start)*chunkSize || part.Length != length ||
			part.StoredLength == 0 {

			return fmt.Errorf("invalid checkpoint for part %v", part.Number)
		}
	}

	return nil
}
