package zones

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Handles a call that releases resources of a zone that is not available.
// For a temporarily unavailable zone the call is queued first and is made
// after the zone comes back. For a disabled zone it is just skipped.
func release(
	ctx context.Context,
	queue DeletionQueue,
	zoneID string,
	state State,
	method string,
	entry DeletionEntry,
) error {

	if state == Unavailable {
		if queue == nil {
			return errors.NewNonRetriableErrorf(
				"can't defer %v of %v: deletion queue is not configured",
				method,
				entry.ID,
			)
		}

		entry.ZoneID = zoneID
		err := queue.Put(ctx, entry)
		if err != nil {
			return errors.NewRetriableError(err)
		}

		logging.Warn(
			ctx,
			"Deferred %v of %v: zone %v is unavailable",
			method,
			entry.ID,
			zoneID,
		)
		return nil
	}

	logging.Warn(
		ctx,
		"Skipping %v of %v: zone %v is %v",
		method,
		entry.ID,
		zoneID,
		state,
	)
	return nil
}
