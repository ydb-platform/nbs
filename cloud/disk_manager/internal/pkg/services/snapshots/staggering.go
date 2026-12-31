package snapshots

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"
)

////////////////////////////////////////////////////////////////////////////////

func parseCreateSnapshotStaggeringWindow(value string) (time.Duration, error) {
	window, err := time.ParseDuration(value)
	if err != nil || window < 0 {
		return 0, fmt.Errorf(
			"CreateSnapshotStaggeringWindow must be a non-negative duration, got %q",
			value,
		)
	}
	return window, nil
}

// The caller only computes an offset for a positive window.
func snapshotStartOffset(
	idempotencyKey string,
	snapshotID string,
	zoneID string,
	diskID string,
	window time.Duration,
) time.Duration {

	var data []byte
	for _, value := range []string{idempotencyKey, snapshotID, zoneID, diskID} {
		data = binary.BigEndian.AppendUint64(data, uint64(len(value)))
		data = append(data, value...)
	}

	digest := sha256.Sum256(data)
	hash := binary.BigEndian.Uint64(digest[:8])
	return time.Duration(hash % uint64(window))
}
