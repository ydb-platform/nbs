package backup

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type objectReaderFunc func(
	context.Context,
	string,
) (persistence.S3Object, error)

func (f objectReaderFunc) GetObject(
	ctx context.Context,
	key string,
) (persistence.S3Object, error) {

	return f(ctx, key)
}

////////////////////////////////////////////////////////////////////////////////

func TestMultiS3ObjectReader(t *testing.T) {
	missing := errors.NewSilentNonRetriableErrorf("missing")
	transient := errors.NewRetriableErrorf("unavailable")
	permanent := errors.NewNonRetriableErrorf("decryption failed")

	for index, firstError := range []error{missing, transient, permanent} {
		name := []string{"missing", "transient", "permanent"}[index]
		t.Run(name, func(t *testing.T) {
			first := objectReaderFunc(func(
				context.Context,
				string,
			) (persistence.S3Object, error) {

				return persistence.S3Object{}, firstError
			})

			second := objectReaderFunc(func(
				_ context.Context,
				key string,
			) (persistence.S3Object, error) {

				require.Equal(t, "key", key)
				return persistence.S3Object{Data: []byte("payload")}, nil
			})

			reader, err := NewMultiS3ObjectReader(
				[]ObjectReader{first, second},
			)
			require.NoError(t, err)

			object, err := reader.GetObject(context.Background(), "key")
			require.NoError(t, err)
			require.Equal(t, []byte("payload"), object.Data)
		})
	}

	for _, test := range []struct {
		name      string
		failures  []error
		retriable bool
		silent    bool
	}{
		{"all silent", []error{missing, missing}, false, true},
		{"transient then missing", []error{transient, missing}, true, false},
		{"missing then transient", []error{missing, transient}, true, false},
		{
			"permanent then transient",
			[]error{permanent, transient},
			true,
			false,
		},
		{"permanent then missing", []error{permanent, missing}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var readers []ObjectReader
			for _, failure := range test.failures {
				failure := failure
				readers = append(readers, objectReaderFunc(func(
					context.Context,
					string,
				) (persistence.S3Object, error) {

					return persistence.S3Object{}, failure
				}))
			}

			reader, err := NewMultiS3ObjectReader(readers)
			require.NoError(t, err)

			_, err = reader.GetObject(
				context.Background(),
				"key",
			)
			require.Error(t, err)
			require.Equal(t, test.retriable, errors.CanRetry(err))
			require.Equal(t, test.silent, errors.IsSilent(err))

			for _, failure := range test.failures {
				require.Contains(t, err.Error(), failure.Error())
			}
		})
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestMultiS3ObjectReaderStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	first := objectReaderFunc(func(
		context.Context,
		string,
	) (persistence.S3Object, error) {

		cancel()
		return persistence.S3Object{}, ctx.Err()
	})

	second := objectReaderFunc(func(
		context.Context,
		string,
	) (persistence.S3Object, error) {

		t.Fatal("reader called after cancellation")
		return persistence.S3Object{}, nil
	})

	reader, err := NewMultiS3ObjectReader([]ObjectReader{first, second})
	require.NoError(t, err)

	_, err = reader.GetObject(
		ctx,
		"key",
	)
	require.ErrorIs(t, err, context.Canceled)
}

////////////////////////////////////////////////////////////////////////////////

func TestMultiS3ObjectReaderRejectsEmptySources(t *testing.T) {
	reader, err := NewMultiS3ObjectReader(nil)
	require.Nil(t, reader)
	require.ErrorContains(t, err, "at least one backup S3 reader is required")
	require.False(t, errors.CanRetry(err))
}
