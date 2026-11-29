package dataplane

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
)

type backupChunkDeleterMock struct {
	mock.Mock
}

func (m *backupChunkDeleterMock) DeleteChunks(ctx context.Context, ids []string) ([]string, error) {
	args := m.Called(ctx, ids)
	return args.Get(0).([]string), args.Error(1)
}

func chunkIDs(first, count int) []string {
	ids := make([]string, count)
	for i := range ids {
		ids[i] = strconv.Itoa(first + i)
	}
	return ids
}

// A page of the queue is sent in requests of backupChunkDeleteRequestSize
// keys. Each request confirms its own keys, and the keys of a failed key or
// request wait in the queue for the next run.
func TestDeleteBackupChunksTaskConfirmsPartialBatches(t *testing.T) {
	ctx := test.NewContext()
	follower := &backupChunkDeleterMock{}
	storage := storage_mocks.NewStorageMock()

	pageSize := 2 * backupChunkDeleteRequestSize
	task := deleteBackupChunksTask{
		storage:       storage,
		backupS3:      follower,
		batchSize:     pageSize,
		inflightLimit: 2,
		registry:      metrics.NewEmptyRegistry(),
	}

	// The first page is deleted in full by two requests.
	firstPage := chunkIDs(0, pageSize)
	for i := 0; i < pageSize; i += backupChunkDeleteRequestSize {
		request := firstPage[i : i+backupChunkDeleteRequestSize]
		follower.On("DeleteChunks", ctx, request).Return(request, nil).Once()
		storage.On("BackupChunksDeleted", ctx, request).Return(nil).Once()
	}

	// The second page ends with a key S3 refuses and a request that fails.
	deleted := chunkIDs(pageSize, backupChunkDeleteRequestSize-1)
	partialRequest := append(deleted, "failed-key")
	failedRequest := []string{"failed-request"}
	secondPage := append(partialRequest, failedRequest...)
	s3Err := errors.NewRetriableErrorf("S3 delete failed")
	follower.On("DeleteChunks", ctx, partialRequest).Return(deleted, s3Err).Once()
	storage.On("BackupChunksDeleted", ctx, deleted).Return(nil).Once()
	follower.On("DeleteChunks", ctx, failedRequest).Return([]string(nil), s3Err).Once()

	storage.On("GetBackupChunksToDelete", ctx, "", pageSize).Return(firstPage, nil).Once()
	storage.On("GetBackupChunksToDelete", ctx, firstPage[pageSize-1], pageSize).Return(secondPage, nil).Once()
	// The run stops reading once a request has failed; the page after the
	// second one is read only if the failure is noticed later.
	storage.On("GetBackupChunksToDelete", ctx, "failed-request", pageSize).Return([]string{}, nil).Maybe()
	require.ErrorIs(t, task.Run(ctx, nil), s3Err)

	// The next run finds only the two keys that were not confirmed.
	pending := []string{"failed-request", "failed-key"}
	storage.On("GetBackupChunksToDelete", ctx, "", pageSize).Return(pending, nil).Once()
	storage.On("GetBackupChunksToDelete", ctx, "failed-key", pageSize).Return([]string{}, nil).Once()
	follower.On("DeleteChunks", ctx, pending).Return(pending, nil).Once()
	storage.On("BackupChunksDeleted", ctx, pending).Return(nil).Once()
	storage.On("GetBackupChunksToDelete", ctx, "", pageSize).Return([]string{}, nil).Once()
	require.ErrorIs(t, task.Run(ctx, nil), errors.NewInterruptExecutionError())

	follower.AssertExpectations(t)
	storage.AssertExpectations(t)
}
