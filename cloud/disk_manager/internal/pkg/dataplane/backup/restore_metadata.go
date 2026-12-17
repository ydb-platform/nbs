package backup

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// The caller supplies a deduplicated diff against current database IDs.
// Only workers read S3; the caller serializes writes into bounded batches.
func RestoreMetadata[Meta any](
	ctx context.Context,
	ids []string,
	workerCount int,
	batchSize int,
	read func(context.Context, string) (Meta, error),
	write func(context.Context, []Meta) error,
) error {

	if workerCount <= 0 || batchSize <= 0 {
		return errors.NewNonRetriableErrorf(
			"restore metadata worker count and batch size must be positive",
		)
	}

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()

	var readFailures atomic.Int64
	jobs := make(chan string)
	results := make(chan Meta, workerCount)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(jobs)
		for _, id := range ids {
			select {
			case jobs <- id:
			case <-ctx.Done():
				return
			}
		}
	}()

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case id, ok := <-jobs:
					if !ok {
						return
					}

					meta, err := read(ctx, id)
					if err != nil {
						readFailures.Add(1)
						logging.Warn(
							ctx,
							"failed to read backup metadata for %v: %v",
							id,
							err,
						)
						continue
					}

					select {
					case results <- meta:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	batch := make([]Meta, 0, batchSize)
	for meta := range results {
		if err := ctx.Err(); err != nil {
			return err
		}

		batch = append(batch, meta)
		if len(batch) == batchSize {
			if err := write(ctx, batch); err != nil {
				return err
			}

			batch = make([]Meta, 0, batchSize)
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if len(batch) != 0 {
		if err := write(ctx, batch); err != nil {
			return err
		}
	}

	if count := readFailures.Load(); count != 0 {
		return errors.NewRetriableErrorf(
			"failed to read backup metadata for %v resources",
			count,
		)
	}

	return nil
}
