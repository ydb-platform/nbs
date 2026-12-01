package snapshots

import (
	"testing"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/test"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	resources_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func TestDeleteBackupMetaTask(t *testing.T) {
	ctx := test.NewContext()

	s3, err := test.NewS3Client()
	require.NoError(t, err)

	exists, err := s3.BucketExists(ctx, backupTestBucket)
	require.NoError(t, err)
	if !exists {
		err = s3.CreateBucket(ctx, backupTestBucket)
		require.NoError(t, err)
	}

	backupS3, err := backup.NewS3(
		s3,
		backupTestBucket,
		t.Name(),
		"kek1",
		make([]byte, 32),
		0, // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	encryptedDEK, err := backupS3.NewEncryptedDEK()
	require.NoError(t, err)

	metaKey := backup.SnapshotMetaKey("disk1", "snap1")
	err = backupS3.PutObject(
		ctx,
		metaKey,
		encryptedDEK,
		persistence.S3Object{Data: []byte("{}")},
	)
	require.NoError(t, err)

	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("delete-meta")

	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"dataplane.DeleteBackupSnapshotData",
		"",
		mock.MatchedBy(func(request *dataplane_protos.DeleteBackupSnapshotDataRequest) bool {
			return request.SnapshotId == "snap1"
		}),
	).Return("dataplane1", nil)
	scheduler.On(
		"WaitTask",
		mock.Anything,
		execCtx,
		"dataplane1",
	).Return(&empty.Empty{}, nil)
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{{
		DiskID:     "disk1",
		SnapshotID: "snap1",
	}}, nil).Once()
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{}, nil).Once()
	storage.On(
		"SnapshotBackupDeletionsCompleted",
		mock.Anything,
		[]string{"snap1"},
	).Return(nil)

	task := &deleteBackupMetaTask{
		scheduler: scheduler,
		storage:   storage,
		backupS3:  backupS3,
		batchSize: 10,
	}

	err = task.Run(ctx, execCtx)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)

	_, err = s3.GetObject(ctx, backupTestBucket, backupS3.Key(metaKey))
	require.Error(t, err)
}

// A snapshot whose record has no disk ID has no valid key for its meta: only
// its data is deleted.
func TestDeleteBackupMetaTaskDeletesDataOfSnapshotWithoutDisk(t *testing.T) {
	ctx := test.NewContext()

	storage := resources_mocks.NewStorageMock()
	scheduler := tasks_mocks.NewSchedulerMock()
	execCtx := tasks_mocks.NewExecutionContextMock()
	execCtx.On("GetTaskID").Return("delete-meta")

	scheduler.On(
		"ScheduleTask",
		mock.Anything,
		"dataplane.DeleteBackupSnapshotData",
		"",
		mock.MatchedBy(func(request *dataplane_protos.DeleteBackupSnapshotDataRequest) bool {
			return request.SnapshotId == "snap1"
		}),
	).Return("dataplane1", nil)
	scheduler.On(
		"WaitTask",
		mock.Anything,
		execCtx,
		"dataplane1",
	).Return(&empty.Empty{}, nil)
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{{SnapshotID: "snap1"}}, nil).Once()
	storage.On(
		"GetSnapshotBackupDeleteQueue",
		mock.Anything,
		10,
	).Return([]resources.SnapshotBackupID{}, nil).Once()
	storage.On(
		"SnapshotBackupDeletionsCompleted",
		mock.Anything,
		[]string{"snap1"},
	).Return(nil)

	task := &deleteBackupMetaTask{
		scheduler: scheduler,
		storage:   storage,
		// The task must not touch the bucket for such a snapshot.
		backupS3:  nil,
		batchSize: 10,
	}

	err := task.Run(ctx, execCtx)
	require.True(t, errors.Is(err, errors.NewInterruptExecutionError()))
	mock.AssertExpectationsForObjects(t, storage, scheduler, execCtx)
}
