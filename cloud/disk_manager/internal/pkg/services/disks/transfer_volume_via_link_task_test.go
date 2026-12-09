package disks

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	cell_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources/mocks"
	disks_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

type transferPreparation = func(context.Context, *persistence.Transaction) error

type volumeTransferTest struct {
	t         *testing.T
	ctx       context.Context
	factory   *nbs_mocks.FactoryMock
	target    *nbs_mocks.ClientMock
	pair      *nbs_mocks.MultiZoneClientMock
	source    *nbs_mocks.ClientMock
	storage   *storage_mocks.StorageMock
	scheduler *tasks_mocks.SchedulerMock
	exec      *tasks_mocks.ExecutionContextMock
	task      *transferVolumeViaLinkTask
	link      nbs.VolumeLink
	selector  *cell_mocks.CellSelectorMock
}

////////////////////////////////////////////////////////////////////////////////

func volumeLinkTaskRequest(sameCell bool) *protos.TransferVolumeViaLinkRequest {
	request := &protos.TransferVolumeViaLinkRequest{
		LogicalDiskId:              "leader",
		DstCellId:                  "target-cell",
		ExpectedSourceCreateTaskId: "create-task",
		ExpectedSourceCellId:       "source-cell",
	}

	if sameCell {
		request.DstCellId = "source-cell"
	}

	return request
}

func newVolumeTransferTest(t *testing.T, sameCell bool) *volumeTransferTest {
	link := nbs.VolumeLink{
		LeaderDiskID:   "leader",
		LeaderCellID:   "source-cell",
		FollowerDiskID: "leader",
		FollowerCellID: "target-cell",
	}

	if sameCell {
		link.FollowerDiskID = "leader-copy"
		link.FollowerCellID = link.LeaderCellID
	}

	e := &volumeTransferTest{
		t:         t,
		ctx:       context.Background(),
		factory:   nbs_mocks.NewFactoryMock(),
		pair:      &nbs_mocks.MultiZoneClientMock{},
		source:    nbs_mocks.NewClientMock(),
		target:    nbs_mocks.NewClientMock(),
		storage:   storage_mocks.NewStorageMock(),
		scheduler: tasks_mocks.NewSchedulerMock(),
		exec:      tasks_mocks.NewExecutionContextMock(),
		selector:  cell_mocks.NewCellSelectorMock(),
		link:      link,
	}

	if sameCell {
		e.target = e.source
	}

	e.task = &transferVolumeViaLinkTask{
		nbsFactory:   e.factory,
		storage:      e.storage,
		scheduler:    e.scheduler,
		cellSelector: e.selector,
		request:      volumeLinkTaskRequest(sameCell),
		state: &protos.TransferVolumeViaLinkTaskState{
			SrcDisk: &types.Disk{
				ZoneId: link.LeaderCellID,
				DiskId: link.LeaderDiskID,
			},
			DstDisk: &types.Disk{
				ZoneId: link.FollowerCellID,
				DiskId: link.FollowerDiskID,
			},
			DiskLocked:  true,
			BlockSize:   4096,
			BlocksCount: 10,
		},
	}

	e.exec.On("IsNonCancellable").Return(true).Maybe()
	e.exec.On("GetTaskID").Return("task-id").Maybe()
	e.factory.On("GetClient", e.ctx, link.LeaderCellID).Return(e.source, nil).Maybe()
	return e
}

func (e *volumeTransferTest) allowSaves() {
	e.exec.On("SaveState", e.ctx).Return(nil).Maybe()
}

func readyDiskMeta() *resources.DiskMeta {
	return &resources.DiskMeta{
		ID:           "leader",
		ZoneID:       "source-cell",
		CreateTaskID: "create-task",
		CreatedAt:    time.Unix(1, 0),
	}
}

func (e *volumeTransferTest) expectLock() {
	e.t.Helper()
	e.expectInitialLock(readyDiskMeta(), nil)
}

func (e *volumeTransferTest) expectInitialLock(
	meta *resources.DiskMeta,
	err error,
) *mock.Call {

	e.t.Helper()
	e.storage.On(
		"LockDisk",
		e.ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: e.task.request.LogicalDiskId,
			TaskID: "task-id",
		},
	).Return(meta, err).Once()
	return e.expectAcquisitionCheckpoint(err)
}

func (e *volumeTransferTest) expectAcquisitionCheckpoint(result error) *mock.Call {
	e.t.Helper()
	return e.exec.On(
		"SaveStateWithPreparation",
		e.ctx,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		err := args.Get(1).(transferPreparation)(e.ctx, nil)
		if result == nil {
			require.NoError(e.t, err)
		} else {
			require.Error(e.t, err)
			require.Equal(
				e.t,
				errors.ErrorForTracing(result),
				errors.ErrorForTracing(err),
			)
		}
	}).Return(result).Once()
}

func (e *volumeTransferTest) restartTask(state []byte) {
	e.t.Helper()
	request, err := proto.Marshal(e.task.request)
	require.NoError(e.t, err)
	restored := &transferVolumeViaLinkTask{
		nbsFactory:   e.factory,
		storage:      e.storage,
		scheduler:    e.scheduler,
		cellSelector: e.selector,
	}

	require.NoError(e.t, restored.Load(request, state))
	e.task = restored
}

func (e *volumeTransferTest) expectPreparation(
	physicalID string,
	meta *resources.DiskMeta,
) {

	e.task.state = &protos.TransferVolumeViaLinkTaskState{}
	e.expectInitialLock(meta, nil)
	e.factory.On("HasClient", "source-cell").Return(true).Maybe()
	if e.task.request.DstCellId != "source-cell" {
		e.factory.On("HasClient", "target-cell").Return(true).Once()
	}

	e.source.On("Describe", e.ctx, e.task.request.LogicalDiskId).Return(
		nbs.DiskParams{DiskID: physicalID, BlockSize: 4096, BlocksCount: 10},
		nil,
	).Once()
	e.selector.On(
		"CellsShareZone",
		"source-cell",
		e.link.FollowerCellID,
	).Return(true).Once()
}

func (e *volumeTransferTest) expectLinkInfo() *mock.Call {
	e.t.Helper()
	return e.source.On("GetVolumeLinkInfo", e.ctx, e.link)
}

func (e *volumeTransferTest) expectTargetRead(link nbs.VolumeLink) *mock.Call {
	e.t.Helper()
	target := e.target
	if link.LeaderCellID == link.FollowerCellID {
		target = e.source
	}

	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(target, nil).Maybe()
	return target.On("DescribePhysicalVolume", e.ctx, link.FollowerDiskID)
}

func (e *volumeTransferTest) ownedTarget(link nbs.VolumeLink) nbs.PhysicalVolume {
	sourceID := link.LeaderDiskID
	if link.LeaderCellID != link.FollowerCellID {
		sourceID = link.LeaderCellID + "/" + sourceID
	}

	return nbs.PhysicalVolume{
		MediaKind:     core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
		BlockSize:     4096,
		BlocksCount:   10,
		ConfigVersion: 7,
		Tags: map[string]string{
			"volume-link-task-id": "task-id",
			"source-disk-id":      sourceID,
		},
	}
}

func (e *volumeTransferTest) expectOwnedTarget() {
	e.expectTargetRead(e.link).Return(e.ownedTarget(e.link), nil).Once()
}

func (e *volumeTransferTest) expectCreateTarget(link nbs.VolumeLink) *mock.Call {
	e.t.Helper()
	volume := e.ownedTarget(link)
	tags := "source-disk-id=" + volume.Tags["source-disk-id"] +
		",volume-link-task-id=task-id"
	e.expectTargetRead(link).Return(
		nbs.PhysicalVolume{},
		&nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND},
	).Once()
	e.factory.On(
		"GetMultiZoneClient",
		link.LeaderCellID,
		link.FollowerCellID,
	).Return(e.pair, nil).Once()
	return e.pair.On("CreateVolumeLinkTarget", e.ctx, mock.Anything, link, tags)
}

func (e *volumeTransferTest) expectFinish(
	execCtx tasks.ExecutionContext,
	catalogError error,
) {

	if !e.task.state.TargetFinalized {
		volume := e.ownedTarget(e.link)
		delete(volume.Tags, "source-disk-id")
		e.expectTargetRead(e.link).Return(volume, nil).Once()
		e.target.On(
			"RemoveVolumeTags",
			e.ctx,
			e.link.FollowerDiskID,
			volume.ConfigVersion,
			[]string{"volume-link-task-id=task-id"},
		).Return(nil).Once()
		e.expectTargetRead(e.link).Return(nbs.PhysicalVolume{}, nil).Once()
	}

	if e.task.state.IncrementalCleanupTaskId == "" {
		key := "task-id_delete_disk_from_incremental"
		if e.task.state.IncrementalCleanupAttempt != 0 {
			key += fmt.Sprintf("_%d", e.task.state.IncrementalCleanupAttempt)
		}

		e.scheduler.On(
			"ScheduleTask",
			mock.MatchedBy(func(ctx context.Context) bool {
				return headers.GetIdempotencyKey(ctx) == key
			}),
			"dataplane.DeleteDiskFromIncremental",
			"",
			&dataplane_protos.DeleteDiskFromIncrementalRequest{
				Disk: &types.Disk{ZoneId: "source-cell", DiskId: "leader"},
			},
		).Return("cleanup-id", nil).Once()
	}

	e.scheduler.On(
		"WaitTask",
		e.ctx,
		execCtx,
		"cleanup-id",
	).Return(&empty.Empty{}, nil).Once()
	e.storage.On(
		"FinishDiskTransfer",
		e.ctx,
		mock.Anything,
		resources.FinishDiskTransferParams{
			DiskID:       "leader",
			SourceCellID: "source-cell",
			TargetCellID: e.link.FollowerCellID,
			CreateTaskID: "create-task",
			TaskID:       "task-id",
		},
	).Return(catalogError).Once()
	e.exec.On(
		"FinishWithPreparation",
		e.ctx,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		err := args.Get(1).(transferPreparation)(e.ctx, nil)
		if catalogError == nil {
			require.NoError(e.t, err)
		} else {
			require.ErrorIs(e.t, err, catalogError)
		}
	}).Return(catalogError).Once()
}

func (e *volumeTransferTest) assertExpectations() {
	mock.AssertExpectationsForObjects(
		e.t,
		e.factory,
		e.pair,
		e.target,
		e.source,
		e.storage,
		e.scheduler,
		e.exec,
		e.selector,
	)
}

func (e *volumeTransferTest) expectFailureRelease() {
	e.storage.On(
		"UnlockDisk",
		e.ctx,
		mock.Anything,
		e.task.request.LogicalDiskId,
		"task-id",
	).Return(nil).Once()
	e.exec.On(
		"FinishWithNonCancellableErrorAndPreparation",
		e.ctx,
		mock.Anything,
		mock.Anything,
	).Run(func(args mock.Arguments) {
		require.True(e.t, errors.IsNonCancellable(args.Error(1)))
		require.True(e.t, e.task.state.LockReleased)
		require.NoError(
			e.t,
			args.Get(2).(transferPreparation)(e.ctx, nil),
		)
	}).Return(nil).Once()
}

////////////////////////////////////////////////////////////////////////////////

func TestTransferVolumeViaLinkCreatesTargetAndLink(t *testing.T) {
	for _, test := range []struct {
		name     string
		sameCell bool
		imageID  string
	}{
		{"cross-cell/from-image", false, "image"},
		{"same-cell", true, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, test.sameCell)
			meta := readyDiskMeta()
			meta.SrcImageID = test.imageID

			// Resolve the catalog disk and create its tagged physical follower.
			e.expectPreparation("leader", meta)
			e.allowSaves()
			e.expectCreateTarget(e.link).Run(func(args mock.Arguments) {
				require.False(t, e.task.state.TargetCreated)
				require.NoError(t, args.Get(1).(func() error)())
			}).Return(nil).Once()
			e.expectOwnedTarget()
			e.expectLinkInfo().Return(
				nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
				nil,
			).Once()
			e.source.On("CreateVolumeLink", e.ctx, e.link).Return(nil).Once()
			e.expectLinkInfo().Return(
				nbs.VolumeLinkInfo{
					Status:   nbs.VolumeLinkStatusCompleted,
					LinkUUID: "uuid",
				},
				nil,
			).Once()
			e.expectFinish(e.exec, nil)

			// Commit the reported completion and release the logical disk lock.
			require.NoError(t, e.task.Run(e.ctx, e.exec))
			require.Equal(t, "uuid", e.task.state.LinkUUID)
			require.True(t, e.task.state.LockReleased)
			metadata, err := e.task.GetMetadata(e.ctx)
			require.NoError(t, err)
			reported := metadata.(*disk_manager.TransferVolumeViaLinkMetadata)
			require.Equal(t, "uuid", reported.LinkUuid)
			require.Equal(t, string(nbs.VolumeLinkStatusCompleted), reported.Status)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkWaitsForNbsCompletion(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.ctx = ctx
	e.factory.On("GetClient", ctx, "source-cell").Return(e.source, nil).Once()
	e.allowSaves()
	e.task.state.TargetCreated = true
	e.task.state.LinkCreated = true
	e.task.state.LinkCreationStarted = true
	e.expectLinkInfo().Run(func(mock.Arguments) { cancel() }).Return(
		nbs.VolumeLinkInfo{
			Status:   nbs.VolumeLinkStatusLeadershipTransferred,
			LinkUUID: "uuid",
		},
		nil,
	).Once()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(ctx, e.exec), context.Canceled)
	require.Equal(
		t,
		string(nbs.VolumeLinkStatusLeadershipTransferred),
		e.task.state.Status,
	)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkDoesNotRecreateDisappearedLink(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.TargetCreated = true
	e.task.state.LinkCreated = true
	e.task.state.LinkUUID = "uuid"
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{Status: nbs.VolumeLinkStatusNotFound},
		nil,
	).Once()
	e.expectLock()

	// An observed link cannot be replaced by a second link.
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRejectsMissingRequiredParameters(t *testing.T) {
	for _, field := range []string{"disk-id", "source-create-task-id", "source-cell-id"} {
		t.Run(field, func(t *testing.T) {
			request := volumeLinkTaskRequest(false)
			switch field {
			case "disk-id":
				request.LogicalDiskId = ""
			case "source-create-task-id":
				request.ExpectedSourceCreateTaskId = ""
			case "source-cell-id":
				request.ExpectedSourceCellId = ""
			}

			task := &transferVolumeViaLinkTask{
				request: request,
				state:   &protos.TransferVolumeViaLinkTaskState{},
			}

			require.ErrorIs(
				t,
				task.Run(context.Background(), tasks_mocks.NewExecutionContextMock()),
				errors.NewEmptyNonCancellableError(),
			)
		})
	}
}

func TestTransferVolumeViaLinkUsesPreparedNamesAfterRestart(t *testing.T) {
	e := newVolumeTransferTest(t, true)
	e.allowSaves()
	e.link.LeaderDiskID = "leader-copy"
	e.link.FollowerDiskID = "leader"
	e.task.state.SrcDisk.DiskId = "leader-copy"
	e.task.state.DstDisk.DiskId = "leader"
	e.task.state.TargetCreated = true
	e.task.state.LinkCreated = true
	e.task.state.LinkCreationStarted = true
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.LinkUUID = "uuid"

	// Resume from the physical IDs persisted before handover.
	state, err := e.task.Save()
	require.NoError(t, err)
	e.restartTask(state)
	e.expectFinish(e.exec, nil)
	e.expectLock()
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	e.source.AssertNumberOfCalls(t, "Describe", 0)
	e.source.AssertNumberOfCalls(t, "GetVolumeLinkInfo", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRetriesCatalogFinalization(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.TargetFinalized = true
	e.task.state.IncrementalCleanupTaskId = "cleanup-id"
	failure := fmt.Errorf("database unavailable")
	e.expectFinish(e.exec, failure)
	e.expectLock()
	err := e.task.Run(e.ctx, e.exec)
	require.ErrorIs(t, err, errors.NewEmptyRetriableError())
	require.False(t, errors.Is(err, errors.NewEmptyNonCancellableError()))

	// Retry only the outstanding catalog transaction.
	e.expectFinish(e.exec, nil)
	e.expectLock()
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	e.source.AssertNumberOfCalls(t, "GetVolumeLinkInfo", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkCleansUpBeforeLinkCreation(t *testing.T) {
	for _, test := range []struct {
		name    string
		failure error
	}{
		{"task-error", errors.NewNonRetriableErrorf("invalid response")},
		{"nbs-error", &nbs_client.ClientError{
			Code:    nbs_client.E_ARGUMENT,
			Message: "invalid request",
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.expectFailureRelease()
			e.allowSaves()
			e.task.state.TargetCreated = true
			e.expectOwnedTarget()
			e.expectLinkInfo().Return(nbs.VolumeLinkInfo{}, test.failure).Once()
			e.expectOwnedTarget()
			e.target.On(
				"DeletePhysicalVolume",
				e.ctx,
				e.link.FollowerDiskID,
			).Return(nil).Once()
			e.expectLock()
			require.ErrorIs(
				t,
				e.task.Run(e.ctx, e.exec),
				errors.NewEmptyNonCancellableError(),
			)
			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.TargetCreated)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkDoesNotAdvanceAfterAdmissionSaveFails(t *testing.T) {
	for _, test := range []struct {
		name     string
		failure  error
		expected error
	}{
		{
			name:     "checkpoint",
			failure:  errors.NewNonRetriableErrorf("storage unavailable"),
			expected: errors.NewEmptyRetriableError(),
		},
		{
			name:     "stale-worker",
			failure:  errors.NewWrongGenerationError(),
			expected: errors.NewWrongGenerationError(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.task.state = &protos.TransferVolumeViaLinkTaskState{}
			checkpoint := e.expectInitialLock(readyDiskMeta(), nil)
			checkpoint.Return(test.failure)

			// A failed lock transaction must not reach NBS.
			require.ErrorIs(t, e.task.Run(e.ctx, e.exec), test.expected)
			require.False(t, e.task.state.DiskLocked)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkRejectsUnreadyCatalogDisk(t *testing.T) {
	for _, name := range []string{"missing", "creating", "deleting", "placement-group"} {
		t.Run(name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.allowSaves()
			e.task.state = &protos.TransferVolumeViaLinkTaskState{}
			meta := readyDiskMeta()
			switch name {
			case "missing":
				meta = nil
			case "creating":
				meta.CreatedAt = time.Time{}
			case "deleting":
				meta.DeleteTaskID = "delete-task"
			case "placement-group":
				meta.PlacementGroupID = "pg"
			}

			var admissionError error
			if meta == nil {
				admissionError = errors.NewNonRetriableErrorf("source disk was not found")
			}

			e.expectInitialLock(meta, admissionError)
			if admissionError == nil {
				e.expectFailureRelease()
			}

			require.ErrorIs(
				t,
				e.task.Run(e.ctx, e.exec),
				errors.NewEmptyNonCancellableError(),
			)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkRejectsUnknownDestinationCell(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.expectFailureRelease()
	e.task.state = &protos.TransferVolumeViaLinkTaskState{}
	e.expectInitialLock(readyDiskMeta(), nil)
	e.factory.On("HasClient", "source-cell").Return(true).Once()
	e.factory.On("HasClient", "target-cell").Return(false).Once()
	require.ErrorIs(
		t,
		e.task.Run(e.ctx, e.exec),
		errors.NewEmptyNonCancellableError(),
	)
	e.source.AssertNumberOfCalls(t, "Describe", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRejectsChangedUUID(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.TargetCreated = true
	e.task.state.LinkCreated = true
	e.task.state.LinkCreationStarted = true
	e.task.state.LinkUUID = "old-uuid"
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{
			Status:   nbs.VolumeLinkStatusPreparing,
			LinkUUID: "another-uuid",
		},
		nil,
	).Once()
	e.expectLock()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.Equal(t, "old-uuid", e.task.state.LinkUUID)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRetriesTargetFinalization(t *testing.T) {
	for _, test := range []struct {
		name     string
		failure  error
		recovery bool
	}{
		{"temporary", errors.NewRetriableErrorf("temporarily unavailable"), false},
		{"permanent", errors.NewNonRetriableErrorf("target ownership changed"), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.allowSaves()
			e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
			e.expectTargetRead(e.link).Return(
				nbs.PhysicalVolume{},
				test.failure,
			).Once()
			e.expectLock()
			err := e.task.Run(e.ctx, e.exec)
			require.ErrorIs(t, err, errors.NewEmptyRetriableError())
			require.True(t, errors.CanRetry(err))
			require.Equal(
				t,
				string(nbs.VolumeLinkStatusCompleted),
				e.task.state.Status,
			)
			require.Equal(t, test.recovery, e.task.state.RecoveryRequired)
			require.True(t, e.task.state.DiskLocked)
			require.False(t, e.task.state.LockReleased)
			e.exec.AssertNumberOfCalls(t, "FinishWithPreparation", 0)
			e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
			e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkResumesCleanupWithoutRestartingCopy(t *testing.T) {
	for _, test := range []struct {
		name     string
		failure  error
		recovery bool
	}{
		{"temporary", errors.NewRetriableErrorf("cleanup unavailable"), false},
		{"permanent", errors.NewNonRetriableErrorf("cleanup rejected"), true},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.task.state.TargetCreated = true
			e.expectOwnedTarget()
			var persisted []byte
			e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
				var err error
				persisted, err = e.task.Save()
				require.NoError(t, err)
			}).Return(nil)
			e.expectLinkInfo().Return(
				nbs.VolumeLinkInfo{},
				errors.NewNonRetriableErrorf("invalid response"),
			).Once()
			e.expectOwnedTarget()
			e.target.On(
				"DeletePhysicalVolume",
				e.ctx,
				e.link.FollowerDiskID,
			).Return(test.failure).Once()
			e.expectLock()
			err := e.task.Run(e.ctx, e.exec)
			require.ErrorIs(t, err, errors.NewEmptyRetriableError())
			require.True(t, errors.CanRetry(err))
			require.True(t, e.task.state.FailurePending)
			require.Equal(t, test.recovery, e.task.state.RecoveryRequired)
			e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
			e.restartTask(persisted)
			e.expectOwnedTarget()
			e.target.On(
				"DeletePhysicalVolume",
				e.ctx,
				e.link.FollowerDiskID,
			).Return(nil).Once()
			e.expectFailureRelease()
			require.ErrorIs(
				t,
				e.task.Run(e.ctx, e.exec),
				errors.NewEmptyNonCancellableError(),
			)
			require.False(t, e.task.state.TargetCreated)
			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.RecoveryRequired)
			e.source.AssertNumberOfCalls(t, "CreateVolumeLink", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkDoesNotAdoptForeignCompletedLink(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.TargetCreated = true
	e.expectOwnedTarget()
	e.expectLinkInfo().Return(
		nbs.VolumeLinkInfo{
			Status:   nbs.VolumeLinkStatusCompleted,
			LinkUUID: "historical-uuid",
		},
		nil,
	).Once()
	e.expectLock()

	// A completed link without our intent cannot complete our transfer.
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), errors.NewEmptyRetriableError())
	require.True(t, e.task.state.RecoveryRequired)
	require.Empty(t, e.task.state.LinkUUID)
	require.NotEqual(t, string(nbs.VolumeLinkStatusCompleted), e.task.state.Status)
	e.target.AssertNumberOfCalls(t, "DeletePhysicalVolume", 0)
	e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkDoesNotTouchBusyDisk(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state = &protos.TransferVolumeViaLinkTaskState{}
	e.expectInitialLock(nil, errors.NewInterruptExecutionError())
	require.ErrorIs(
		t,
		e.task.Run(e.ctx, e.exec),
		errors.NewInterruptExecutionError(),
	)
	e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
	e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkChoosesNameRelativeToLogicalDiskID(t *testing.T) {
	for _, test := range []struct {
		name, logicalID, physicalID, targetID string
		sameCell                              bool
	}{
		{"same-cell/base", "volume", "volume", "volume-copy", true},
		{"same-cell/copy", "volume", "volume-copy", "volume", true},
		{"cross-cell/base", "volume", "volume", "volume", false},
		{"cross-cell/copy", "volume", "volume-copy", "volume", false},
		{"cross-cell/literal-suffix/base", "volume-copy", "volume-copy", "volume-copy", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, test.sameCell)
			e.task.request.LogicalDiskId = test.logicalID
			e.link.LeaderDiskID = test.physicalID
			e.link.FollowerDiskID = test.targetID
			meta := readyDiskMeta()
			meta.ID = test.logicalID

			// Use the physical source reported by NBS and the logical catalog ID.
			e.expectPreparation(test.physicalID, meta)
			e.allowSaves()
			stop := errors.NewRetriableErrorf("stop after preparation")
			e.expectCreateTarget(e.link).Return(stop).Once()
			require.ErrorIs(t, e.task.Run(e.ctx, e.exec), stop)
			require.Equal(
				t,
				&types.Disk{ZoneId: "source-cell", DiskId: test.physicalID},
				e.task.state.SrcDisk,
			)
			require.Equal(
				t,
				&types.Disk{ZoneId: e.link.FollowerCellID, DiskId: test.targetID},
				e.task.state.DstDisk,
			)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkChecksExpectedZoneAndDefaultCell(t *testing.T) {
	for _, test := range []struct {
		name         string
		zoneID       string
		dstCellID    string
		sourceCellID string
		wantCellID   string
		valid        bool
		withoutCells bool
	}{
		{name: "source-only", wantCellID: "source-cell", valid: true},
		{
			name:       "destination-without-zone",
			dstCellID:  "target-cell",
			wantCellID: "target-cell",
			valid:      true,
		},
		{
			name:       "expected-zone-default-cell",
			zoneID:     "zone-a",
			wantCellID: "source-cell",
			valid:      true,
		},
		{
			name:       "expected-zone-destination",
			zoneID:     "zone-a",
			dstCellID:  "target-cell",
			wantCellID: "target-cell",
			valid:      true,
		},
		{name: "wrong-source-zone", zoneID: "zone-b", dstCellID: "target-cell"},
		{name: "unknown-zone", zoneID: "unknown-zone"},
		{name: "wrong-destination-zone", zoneID: "zone-a", dstCellID: "other-cell"},
		{name: "cross-zone-without-expected-zone", dstCellID: "other-cell"},
		{
			name:         "main-cell",
			zoneID:       "zone-a",
			sourceCellID: "zone-a",
			wantCellID:   "zone-a",
			valid:        true,
		},
		{
			name:         "without-sharding",
			zoneID:       "zone-a",
			sourceCellID: "zone-a",
			wantCellID:   "zone-a",
			valid:        true,
			withoutCells: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.allowSaves()
			e.task.state = &protos.TransferVolumeViaLinkTaskState{}
			e.task.request = &protos.TransferVolumeViaLinkRequest{
				LogicalDiskId:              "leader",
				ZoneId:                     test.zoneID,
				DstCellId:                  test.dstCellID,
				ExpectedSourceCreateTaskId: "create-task",
				ExpectedSourceCellId:       "source-cell",
			}

			config := &cells_config.CellsConfig{Cells: map[string]*cells_config.ZoneCells{
				"zone-a": {Cells: []string{"source-cell", "target-cell"}},
				"zone-b": {Cells: []string{"other-cell"}},
			}}
			if test.withoutCells {
				config = nil
			}

			e.task.cellSelector = cells.NewCellSelector(config, nil, nil, nil)
			meta := readyDiskMeta()
			if test.sourceCellID != "" {
				meta.ZoneID = test.sourceCellID
			}

			e.task.request.ExpectedSourceCellId = meta.ZoneID
			e.expectInitialLock(meta, nil)
			targetCell := test.dstCellID
			if targetCell == "" {
				targetCell = meta.ZoneID
			}

			if targetCell == meta.ZoneID {
				e.factory.On("HasClient", meta.ZoneID).Return(true).Twice()
			} else {
				e.factory.On("HasClient", meta.ZoneID).Return(true).Once()
				e.factory.On("HasClient", targetCell).Return(true).Once()
			}

			if test.valid {
				if meta.ZoneID != "source-cell" {
					e.factory.On("GetClient", e.ctx, meta.ZoneID).Return(e.source, nil).Maybe()
				}

				e.source.On("Describe", e.ctx, "leader").Return(
					nbs.DiskParams{DiskID: "leader", BlockSize: 4096, BlocksCount: 10},
					nil,
				).Once()
				targetID := "leader"
				if test.wantCellID == meta.ZoneID {
					targetID = "leader-copy"
				}

				link := nbs.VolumeLink{
					LeaderDiskID:   "leader",
					LeaderCellID:   meta.ZoneID,
					FollowerDiskID: targetID,
					FollowerCellID: test.wantCellID,
				}

				stop := errors.NewRetriableErrorf("stop after preparation")
				e.expectCreateTarget(link).Return(stop).Once()
				require.ErrorIs(t, e.task.Run(e.ctx, e.exec), stop)
				require.Equal(t, meta.ZoneID, e.task.state.SrcDisk.ZoneId)
				require.Equal(t, test.wantCellID, e.task.state.DstDisk.ZoneId)
				require.Equal(t, targetID, e.task.state.DstDisk.DiskId)
				require.Equal(t, test.dstCellID, e.task.request.DstCellId)
			} else {
				e.expectFailureRelease()
				err := e.task.Run(e.ctx, e.exec)
				require.ErrorIs(t, err, errors.NewEmptyNonCancellableError())
				require.Contains(t, errors.ErrorForTracing(err), "zone")
				require.True(t, e.task.state.LockReleased)
				e.factory.AssertNumberOfCalls(t, "GetClient", 0)
				e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			}

			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkKeepsDefaultDestinationAfterRestart(t *testing.T) {
	e := newVolumeTransferTest(t, true)
	e.expectPreparation("leader", readyDiskMeta())
	e.task.request.DstCellId = ""
	e.allowSaves()
	stop := errors.NewRetriableErrorf("stop after preparation")
	e.expectCreateTarget(e.link).Return(stop).Once()
	require.ErrorIs(t, e.task.Run(e.ctx, e.exec), stop)
	require.Equal(t, "source-cell", e.task.state.DstDisk.ZoneId)
	saved, err := e.task.Save()
	require.NoError(t, err)

	// The saved destination survives a restart.
	e.restartTask(saved)
	e.task.state.Status = string(nbs.VolumeLinkStatusCompleted)
	e.task.state.TargetFinalized = true
	e.task.state.IncrementalCleanupTaskId = "cleanup-id"
	e.expectLock()
	e.expectFinish(e.exec, nil)
	require.NoError(t, e.task.Run(e.ctx, e.exec))
	require.Empty(t, e.task.request.DstCellId)
	require.Equal(t, "source-cell", e.task.state.DstDisk.ZoneId)
	require.True(t, e.task.state.LockReleased)
	e.source.AssertNumberOfCalls(t, "Describe", 1)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkSavesOnlyChangedLinkStatus(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	e.task.state.LinkCreated = true
	e.task.state.LinkCreationStarted = true
	e.task.state.LinkUUID = "uuid"
	e.task.state.Status = string(nbs.VolumeLinkStatusPreparing)
	status := nbs.VolumeLinkInfo{
		Status:   nbs.VolumeLinkStatusPreparing,
		LinkUUID: "uuid",
	}

	for i := 0; i != 3; i++ {
		require.NoError(t, e.task.updateLinkStatus(e.ctx, e.exec, status))
	}

	e.exec.AssertNumberOfCalls(t, "SaveState", 0)
	e.exec.On("SaveState", e.ctx).Return(nil).Once()
	status.Status = nbs.VolumeLinkStatusLeadershipTransferring
	require.NoError(t, e.task.updateLinkStatus(e.ctx, e.exec, status))
	require.Equal(
		t,
		string(nbs.VolumeLinkStatusLeadershipTransferring),
		e.task.state.Status,
	)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkKeepsScheduledSourceIdentity(t *testing.T) {
	for _, field := range []string{"create-task-id", "cell-id"} {
		t.Run(field, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			meta := readyDiskMeta()
			e.storage.On("GetDiskMeta", e.ctx, "leader").Return(meta, nil).Once()

			// Capture the source instance when the service schedules the transfer.
			var scheduled *protos.TransferVolumeViaLinkRequest
			e.scheduler.On(
				"ScheduleNonCancellableTask",
				e.ctx,
				TransferVolumeViaLinkTaskType,
				"",
				"",
				volumeLinkTaskRequest(false),
			).Run(func(args mock.Arguments) {
				scheduled = args.Get(4).(*protos.TransferVolumeViaLinkRequest)
			}).Return("task-id", nil).Once()

			diskService := &service{
				config: &disks_config.DisksConfig{
					PreventConcurrentDiskModifications: proto.Bool(true),
				},
				resourceStorage: e.storage,
				taskScheduler:   e.scheduler,
			}

			_, err := diskService.TransferVolumeViaLink(
				e.ctx,
				&disk_manager.TransferVolumeViaLinkRequest{
					SrcDiskId: "leader",
					DstCellId: "target-cell",
				},
			)
			require.NoError(t, err)
			require.NotNil(t, scheduled)

			// The source changes while the transfer is queued. Reservation
			// succeeds, so the task must validate the returned metadata itself.
			switch field {
			case "create-task-id":
				meta.CreateTaskID = "replacement-create-task"
			case "cell-id":
				meta.ZoneID = "another-cell"
			}

			e.task.request = scheduled
			e.task.state = &protos.TransferVolumeViaLinkTaskState{}
			e.expectInitialLock(meta, nil)
			e.expectFailureRelease()
			e.allowSaves()

			err = e.task.Run(e.ctx, e.exec)
			require.ErrorIs(t, err, errors.NewEmptyNonCancellableError())
			require.ErrorContains(
				t,
				err,
				"changed after transfer was scheduled",
			)
			require.Equal(
				t,
				"create-task",
				scheduled.ExpectedSourceCreateTaskId,
			)
			require.Equal(t, "source-cell", scheduled.ExpectedSourceCellId)
			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.DiskLocked)
			require.Nil(t, e.task.state.SrcDisk)
			require.Nil(t, e.task.state.DstDisk)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkRejectsSameCellLogicalCopySuffix(t *testing.T) {
	for _, destination := range []struct{ name, cellID string }{
		{"default-cell", ""},
		{"explicit-cell", "source-cell"},
	} {
		t.Run(destination.name, func(t *testing.T) {
			e := newVolumeTransferTest(t, false)
			e.task.request.LogicalDiskId = "volume-copy"
			e.task.request.DstCellId = destination.cellID
			e.task.state = &protos.TransferVolumeViaLinkTaskState{}
			meta := readyDiskMeta()
			meta.ID = e.task.request.LogicalDiskId
			e.expectInitialLock(meta, nil)
			e.allowSaves()
			e.expectFailureRelease()

			// A second suffix would leave the catalog name unreachable.
			err := e.task.Run(e.ctx, e.exec)
			require.ErrorIs(t, err, errors.NewEmptyNonCancellableError())
			require.ErrorContains(
				t,
				err,
				"same-cell transfers of logical disk IDs ending in -copy",
			)
			require.True(t, e.task.state.LockReleased)
			require.False(t, e.task.state.DiskLocked)
			require.Nil(t, e.task.state.SrcDisk)
			require.Nil(t, e.task.state.DstDisk)
			e.factory.AssertNumberOfCalls(t, "GetClient", 0)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 0)
			e.assertExpectations()
		})
	}
}

func TestTransferVolumeViaLinkPassesStateSaverToTargetCreation(t *testing.T) {
	e := newVolumeTransferTest(t, false)
	failure := errors.NewWrongGenerationError()
	e.exec.On("SaveState", e.ctx).Return(failure).Once()
	e.expectCreateTarget(e.link).Run(func(args mock.Arguments) {
		require.ErrorIs(t, args.Get(1).(func() error)(), failure)
	}).Return(failure).Once()

	// Stop before creating a target when the execution generation changes.
	require.ErrorIs(t, e.task.ensureTarget(e.ctx, e.exec, e.link), failure)
	require.False(t, e.task.state.TargetCreated)
	e.exec.AssertNumberOfCalls(t, "SaveState", 1)
	e.assertExpectations()
}

func TestTransferVolumeViaLinkRetainsLockAfterSourceChangeDuringCopy(
	t *testing.T,
) {

	e := newVolumeTransferTest(t, false)
	e.allowSaves()
	e.task.state.LinkCreationStarted = true
	meta := readyDiskMeta()
	meta.ZoneID = "another-cell"
	e.storage.On(
		"LockDisk",
		e.ctx,
		mock.Anything,
		resources.LockDiskParams{
			DiskID: "leader",
			TaskID: "task-id",
		},
	).Return(meta, nil).Once()
	e.expectAcquisitionCheckpoint(nil)

	// Do not unlock a disk whose physical copy is already in flight.
	err := e.task.Run(e.ctx, e.exec)
	require.ErrorIs(t, err, errors.NewEmptyRetriableError())
	require.True(t, e.task.state.RecoveryRequired)
	require.True(t, e.task.state.DiskLocked)
	require.False(t, e.task.state.LockReleased)
	e.factory.AssertNumberOfCalls(t, "GetClient", 0)
	e.storage.AssertNumberOfCalls(t, "UnlockDisk", 0)
	e.assertExpectations()
}
