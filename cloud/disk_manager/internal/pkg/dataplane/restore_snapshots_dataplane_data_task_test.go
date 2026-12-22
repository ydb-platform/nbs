package dataplane

import (
	"context"
	"fmt"
	"testing"

	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/chunks"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/operation"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"
)

////////////////////////////////////////////////////////////////////////////////

type restoreMasterLister struct {
	recoveryBackup
	snapshots []*protos.RestoreSnapshotDataRequest
	err       error
}

func (l *restoreMasterLister) ListSnapshots(
	context.Context,
) ([]*protos.RestoreSnapshotDataRequest, error) {

	return l.snapshots, l.err
}

type restoreMasterStorage struct {
	existing  common.StringSet
	finalized int
	finalize  func() error
}

func (s *restoreMasterStorage) ListSnapshots(
	context.Context,
) (storage.SnapshotIDs, error) {

	return storage.SnapshotIDs{Ready: s.existing.DeepCopy()}, nil
}

func (s *restoreMasterStorage) FinalizeRestoreChunkBlobs(
	_ context.Context,
	batchSize int,
	_ func(context.Context, string) (chunks.ChunkBlob, error),
) error {

	s.finalized++
	if s.finalize != nil {
		return s.finalize()
	}

	return nil
}

type restoreMasterExecution struct {
	tasks.ExecutionContext
	task     *restoreSnapshotsDataplaneDataTask
	saved    []byte
	saveErr  error
	saveHook func() error
}

func (e *restoreMasterExecution) GetTaskID() string { return "master" }

func (e *restoreMasterExecution) SaveState(context.Context) error {
	if e.saveErr != nil {
		return e.saveErr
	}

	if e.saveHook != nil {
		if err := e.saveHook(); err != nil {
			return err
		}
	}

	var err error
	e.saved, err = e.task.Save()
	return err
}

type restoreMasterChild struct {
	request *protos.RestoreSnapshotDataRequest
	failed  bool
	ended   bool
}

type restoreMasterScheduler struct {
	tasks.Scheduler
	endedErr     error
	operationErr error
	t            *testing.T
	exec         *restoreMasterExecution
	children     map[string]*restoreMasterChild
	peak         int
	waitErr      error
	scheduleErr  error
	cleanupWaits int
	waitCalls    int
}

func (s *restoreMasterScheduler) ScheduleTask(
	ctx context.Context,
	kind, _ string,
	request proto.Message,
) (string, error) {

	require.Equal(s.t, "dataplane.RestoreSnapshotDataTask", kind)
	snapshot := request.(*protos.RestoreSnapshotDataRequest)
	state := &protos.RestoreSnapshotsDataplaneDataTaskState{}
	require.NoError(s.t, proto.Unmarshal(s.exec.saved, state))
	saved := false
	for _, entry := range state.InflightSnapshots {
		if proto.Equal(entry, snapshot) {
			saved = true
		}
	}

	require.True(s.t, saved, "intent must be saved before scheduling")
	if s.scheduleErr != nil {
		err := s.scheduleErr
		s.scheduleErr = nil
		return "", err
	}

	key := headers.GetIdempotencyKey(ctx)
	require.Equal(s.t,
		snapshot.SnapshotId+"_restore_snapshot_dataplane_metadata_master",
		key,
	)
	if s.children[key] == nil {
		s.children[key] = &restoreMasterChild{
			request: proto.Clone(snapshot).(*protos.RestoreSnapshotDataRequest),
		}
	}

	active := 0
	for _, child := range s.children {
		if !child.ended {
			active++
		}
	}

	if active > s.peak {
		s.peak = active
	}

	return key, nil
}

func (s *restoreMasterScheduler) GetEndedTasks(
	_ context.Context,
	taskIDs []string,
) ([]string, error) {

	if s.endedErr != nil {
		return nil, s.endedErr
	}

	var ended []string
	for _, taskID := range taskIDs {
		if s.children[taskID].ended {
			ended = append(ended, taskID)
		}
	}

	return ended, nil
}

func (s *restoreMasterScheduler) GetOperation(
	_ context.Context,
	taskID string,
) (*operation.Operation, error) {

	if s.operationErr != nil {
		return nil, s.operationErr
	}

	child := s.children[taskID]
	op := &operation.Operation{Done: child.ended || child.failed}
	if child.failed {
		op.Result = &operation.Operation_Error{
			Error: grpc_status.New(grpc_codes.DataLoss, "bad backup").Proto(),
		}
	}

	return op, nil
}

func (s *restoreMasterScheduler) WaitAnyTasksEnded(
	ctx context.Context,
	taskIDs []string,
) ([]string, error) {

	s.waitCalls++
	if s.endedErr != nil {
		return nil, s.endedErr
	}
	if s.waitErr != nil {
		return nil, s.waitErr
	}

	ended, err := s.GetEndedTasks(ctx, taskIDs)
	if err != nil || len(ended) != 0 {
		return ended, err
	}

	require.NotEmpty(s.t, taskIDs)
	taskID := taskIDs[0]
	child := s.children[taskID]
	if child.request.SnapshotId == "bad" {
		child.failed = true
		s.cleanupWaits++
	}

	child.ended = true
	return []string{taskID}, nil
}

func (s *restoreMasterScheduler) WaitTaskEnded(
	_ context.Context,
	taskID string,
) error {

	s.cleanupWaits++
	s.children[taskID].ended = true
	return nil
}

func (s *restoreMasterScheduler) CancelTask(
	_ context.Context,
	taskID string,
) (bool, error) {

	s.children[taskID].failed = true
	return true, nil
}

func newRestoreMasterTest(
	t *testing.T,
	ids ...string,
) (*restoreSnapshotsDataplaneDataTask, *restoreMasterExecution,
	*restoreMasterScheduler, *restoreMasterStorage) {

	lister := &restoreMasterLister{}
	for _, id := range ids {
		lister.snapshots = append(lister.snapshots,
			&protos.RestoreSnapshotDataRequest{
				SnapshotId: id,
				Kind:       protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE,
			},
		)
	}

	store := &restoreMasterStorage{existing: common.NewStringSet()}
	task := &restoreSnapshotsDataplaneDataTask{
		backupFactory: func(
			*backup_config.ReadOnlySnapshotStorageBackupConfig,
		) (recoveryBackup, error) {

			return lister, nil
		},
		storageFactory: func(string) (storage.SnapshotsRestoreStorage, error) {
			return store, nil
		},
		inflightLimit: 2,
		batchSize:     1,
	}
	require.NoError(t, task.Load(restoreMasterRequest(t), nil))
	exec := &restoreMasterExecution{task: task}
	scheduler := &restoreMasterScheduler{
		t:        t,
		exec:     exec,
		children: make(map[string]*restoreMasterChild),
	}
	task.scheduler = scheduler
	store.finalize = func() error {
		for _, child := range scheduler.children {
			require.True(t, child.ended, "finalize only after cleanup")
		}

		return nil
	}
	return task, exec, scheduler, store
}

func TestRestoreMasterFiltersAndLimitsChildren(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(
		t, "ready", "one", "two", "three", "one",
	)
	store.existing.Add("ready")
	ctx := restoreMasterTestContext()
	require.NoError(t, task.Run(ctx, exec))
	require.Len(t, scheduler.children, 3)
	require.Equal(t, 2, scheduler.peak)
	require.Zero(t, store.finalized)
	require.Empty(t, task.state.InflightSnapshots)
}

func TestRestoreMasterContinuesAfterChildFailure(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "bad", "one", "two", "three", "four")
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Equal(t, 1, scheduler.cleanupWaits)
	require.Zero(t, store.finalized)
	require.Len(t, scheduler.children, 5)
	for _, child := range scheduler.children {
		require.True(t, child.ended)
		require.Equal(t, "recovery", child.request.RecoveryId)
	}

	require.Equal(t, []string{"bad"}, task.state.FailedSnapshotIds)
}

func TestRestoreMasterRestartsAfterSchedulingFailure(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one", "two")
	scheduler.scheduleErr = fmt.Errorf("scheduling unavailable")
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, task.state.InflightSnapshots, 1)
	require.Empty(t, scheduler.children)

	require.NoError(t, task.Load(restoreMasterRequest(t), exec.saved))
	require.NoError(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, scheduler.children, 2)
	require.Zero(t, store.finalized)
}

func TestRestoreMasterRestartsWithReadyInflightSnapshot(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one")
	scheduler.waitErr = errors.NewInterruptExecutionError()
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, scheduler.children, 1)
	store.existing.Add("one")
	for _, child := range scheduler.children {
		child.ended = true
	}

	require.NoError(t, task.Load(restoreMasterRequest(t), exec.saved))
	scheduler.waitErr = nil
	require.NoError(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, scheduler.children, 1)
	require.Zero(t, store.finalized)
}

func TestRestoreMasterPropagatesInfrastructureErrors(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one")
	scheduler.waitErr = grpc_status.Error(grpc_codes.Unavailable, "YDB")
	err := task.Run(restoreMasterTestContext(), exec)
	require.Equal(t, scheduler.waitErr, err)
	require.Zero(t, store.finalized)
	require.Len(t, task.state.InflightSnapshots, 1)
}

func TestRestoreMasterDoesNotScheduleUnsavedIntent(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one")
	exec.saveErr = fmt.Errorf("save failed")
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Empty(t, scheduler.children)
	require.Zero(t, store.finalized)
}

func TestRestoreMasterDoesNotFinalizeReferences(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one")
	store.finalize = func() error { return fmt.Errorf("finalization failed") }
	require.NoError(t, task.Run(restoreMasterTestContext(), exec))
	require.Empty(t, task.state.InflightSnapshots)
	store.existing.Add("one")
	store.finalize = nil
	require.NoError(t, task.Load(restoreMasterRequest(t), exec.saved))
	require.NoError(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, scheduler.children, 1)
	require.Zero(t, store.finalized)
}

func TestRestoreMasterCancelWaitsForChildren(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "one", "two")
	scheduler.waitErr = errors.NewInterruptExecutionError()
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.NoError(t, task.Cancel(restoreMasterTestContext(), exec))
	require.Equal(t, 2, scheduler.cleanupWaits)
	require.Zero(t, store.finalized)
}

func TestRestoreMasterEmptyAndInvalidLimits(t *testing.T) {
	task, exec, _, store := newRestoreMasterTest(t)
	require.NoError(t, task.Run(restoreMasterTestContext(), exec))
	require.Zero(t, store.finalized)
	task.inflightLimit = 0
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
}

func restoreMasterTestContext() context.Context {
	return logging.SetLogger(
		context.Background(), logging.NewStderrLogger(logging.InfoLevel),
	)
}

func TestRestoreMasterPropagatesStatusReadErrors(t *testing.T) {
	for _, operationRead := range []bool{false, true} {
		task, exec, scheduler, store := newRestoreMasterTest(t, "one")
		expected := fmt.Errorf("status unavailable")
		if operationRead {
			scheduler.operationErr = expected
		} else {
			scheduler.endedErr = expected
		}

		require.Equal(t, expected, task.Run(restoreMasterTestContext(), exec))
		require.Zero(t, store.finalized)
		require.Len(t, task.state.InflightSnapshots, 1)
	}
}

func TestRestoreMasterRestartsAfterRemovingFailedChild(t *testing.T) {
	task, exec, scheduler, store := newRestoreMasterTest(t, "bad", "good")
	interrupted := false
	exec.saveHook = func() error {
		if scheduler.cleanupWaits == 1 && !interrupted {
			interrupted = true
			return errors.NewInterruptExecutionError()
		}

		return nil
	}
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Zero(t, store.finalized)
	require.NoError(t, task.Load(restoreMasterRequest(t), exec.saved))
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Len(t, scheduler.children, 2)
	require.Equal(t, 1, scheduler.cleanupWaits)
	require.Zero(t, store.finalized)
}

func (l *restoreMasterLister) GetChunkMetadata(
	context.Context, string,
) (chunks.ChunkBlob, error) {

	return chunks.ChunkBlob{Checksum: 123, Compression: "lz4"}, nil
}

func restoreMasterRequest(t *testing.T) []byte {
	request, err := proto.Marshal(
		&protos.RestoreSnapshotsDataplaneDataRequest{
			RecoveryId: "recovery", BackupSource: restoreTestBackupConfig(),
		},
	)
	require.NoError(t, err)
	return request
}

func TestRestoreMasterRequiresRecoveryID(t *testing.T) {
	task, exec, scheduler, _ := newRestoreMasterTest(t, "one")
	task.request.RecoveryId = ""
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
	require.Empty(t, scheduler.children)
	require.NoError(t, task.Load(nil, nil))
	require.Error(t, task.Run(newContext(), exec))
}

func TestRestoreMasterBoundsFailedSnapshotIDs(t *testing.T) {
	task, exec, scheduler, _ := newRestoreMasterTest(t)
	children := make(map[string]*protos.RestoreSnapshotDataRequest)
	for index := 0; index < maxFailedSnapshotIDs+20; index++ {
		id := fmt.Sprintf("failed-%d", index)
		snapshot := &protos.RestoreSnapshotDataRequest{SnapshotId: id}
		children[id] = snapshot
		scheduler.children[id] = &restoreMasterChild{
			request: snapshot, failed: true, ended: true,
		}
	}

	ended, err := task.waitChildren(restoreMasterTestContext(), children)
	require.NoError(t, err)
	require.Len(t, ended, maxFailedSnapshotIDs+20)
	require.Len(t, task.state.FailedSnapshotIds, maxFailedSnapshotIDs)
	require.NoError(t, exec.SaveState(context.Background()))
	require.NoError(t, task.Load(restoreMasterRequest(t), exec.saved))
	// Truncating diagnostics must not turn a failed restore into success.
	require.Error(t, task.Run(restoreMasterTestContext(), exec))
}
