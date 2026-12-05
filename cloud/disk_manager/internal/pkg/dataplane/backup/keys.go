package backup

import (
	"fmt"
)

////////////////////////////////////////////////////////////////////////////////

// The chunk map of a backup keeps the key of its meta in this metadata. The
// map lies under the ID of the snapshot or image alone, so the meta is found
// and deleted by the ID alone, wherever it lies.
const MetaKeyMetadataKey = "Meta-Key"

////////////////////////////////////////////////////////////////////////////////

func SnapshotMetaKey(diskID string, snapshotID string) string {
	return fmt.Sprintf("snapshots/%v/%v/meta.json", diskID, snapshotID)
}

func ImageMetaKey(imageID string) string {
	return fmt.Sprintf("images/%v/meta.json", imageID)
}

func ChunkKey(chunkID string) string {
	return fmt.Sprintf("chunks/%v", chunkID)
}

func ChunkMapKey(snapshotID string) string {
	return fmt.Sprintf("chunk_maps/%v", snapshotID)
}
