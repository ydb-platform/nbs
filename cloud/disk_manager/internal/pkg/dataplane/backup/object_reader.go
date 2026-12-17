package backup

import (
	"context"
	"fmt"
	"strings"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Tries each source in order for every object. Equal keys in different sources
// must contain identical plaintext. At least one source is required.
func NewMultiS3ObjectReader(
	readers []ObjectReader,
) (ObjectReader, error) {

	if len(readers) == 0 {
		return nil, errors.NewNonRetriableErrorf(
			"at least one backup S3 reader is required",
		)
	}

	return &multiS3ObjectReader{
		readers: append([]ObjectReader(nil), readers...),
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

type multiS3ObjectReader struct {
	readers []ObjectReader
}

func (r *multiS3ObjectReader) GetObject(
	ctx context.Context,
	key string,
) (persistence.S3Object, error) {

	var failures []string
	allSilent := true
	allNonRetriable := true

	for index, reader := range r.readers {
		if err := ctx.Err(); err != nil {
			return persistence.S3Object{}, err
		}

		object, err := reader.GetObject(ctx, key)
		if err == nil {
			return object, nil
		}

		failures = append(failures, fmt.Sprintf("source %v: %v", index, err))
		// Preserve the S3 client's silent error for missing objects when
		// every source fails silently. Silent is not a not-found type.
		allSilent = allSilent && errors.IsSilent(err)
		allNonRetriable = allNonRetriable && errors.Is(
			err,
			errors.NewEmptyNonRetriableError(),
		)
	}

	if err := ctx.Err(); err != nil {
		return persistence.S3Object{}, err
	}

	message := fmt.Sprintf(
		"failed to read backup object %q from all sources: %v",
		key,
		strings.Join(failures, "; "),
	)

	if allSilent {
		return persistence.S3Object{}, errors.NewSilentNonRetriableErrorf(
			"%s",
			message,
		)
	}

	if allNonRetriable {
		return persistence.S3Object{}, errors.NewNonRetriableErrorf("%s", message)
	}

	return persistence.S3Object{}, errors.NewRetriableErrorf("%s", message)
}
