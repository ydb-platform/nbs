package disks

import (
	"context"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	core_protos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

type transferTargetTest struct {
	ctx     context.Context
	factory *nbs_mocks.FactoryMock
	client  *nbs_mocks.ClientMock
	pair    *nbs_mocks.MultiZoneClientMock
	exec    *tasks_mocks.ExecutionContextMock
	task    *transferVolumeViaLinkTask
}

func newTransferTargetTest(t *testing.T) *transferTargetTest {
	t.Helper()

	factory := nbs_mocks.NewFactoryMock()
	config := &cells_config.CellsConfig{Cells: map[string]*cells_config.ZoneCells{
		"zone-a": {Cells: []string{"zone-a", "source", "target"}},
		"zone-b": {Cells: []string{"zone-b", "other"}},
	}}
	e := &transferTargetTest{
		ctx:     context.Background(),
		factory: factory,
		client:  nbs_mocks.NewClientMock(),
		pair:    &nbs_mocks.MultiZoneClientMock{},
		exec:    tasks_mocks.NewExecutionContextMock(),
		task: &transferVolumeViaLinkTask{
			nbsFactory:   factory,
			cellSelector: cells.NewCellSelector(config, nil, nil, nil),
			request:      &protos.TransferVolumeViaLinkRequest{},
			state:        &protos.TransferVolumeViaLinkTaskState{},
		},
	}
	t.Cleanup(func() {
		mock.AssertExpectationsForObjects(t, e.factory, e.client, e.pair, e.exec)
	})
	return e
}

// Reload the request and state as another worker would.
func (e *transferTargetTest) restart(t *testing.T, state []byte) {
	t.Helper()
	request, err := proto.Marshal(e.task.request)
	require.NoError(t, err)

	task := &transferVolumeViaLinkTask{
		nbsFactory:   e.factory,
		cellSelector: e.task.cellSelector,
		storage:      e.task.storage,
		scheduler:    e.task.scheduler,
		poolService:  e.task.poolService,
	}
	require.NoError(t, task.Load(request, state))
	e.task = task
}

func (e *transferTargetTest) expectTargetRead(link nbs.VolumeLink) *mock.Call {
	return e.client.On("DescribeWithoutCopyFallback", e.ctx, link.FollowerDiskID)
}

func (e *transferTargetTest) expectCreateTarget(
	link nbs.VolumeLink,
	sourceTag string,
) *mock.Call {

	notFound := &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
	e.expectTargetRead(link).Return(nbs.VolumeInfo{}, notFound).Once()
	e.factory.On(
		"GetMultiZoneClient",
		link.LeaderCellID,
		link.FollowerCellID,
	).Return(e.pair, nil).Once()

	tags := "source-disk-id=" + sourceTag + ",volume-link-task-id=task-id"
	return e.pair.On("CreateVolumeLinkTarget", e.ctx, mock.Anything, link, tags)
}

func ownedTransferTarget(sourceTag string) nbs.VolumeInfo {
	return nbs.VolumeInfo{
		MediaKind:   core_protos.EStorageMediaKind_STORAGE_MEDIA_SSD,
		BlockSize:   4096,
		BlocksCount: 10,
		Tags: map[string]string{
			"source-disk-id":      sourceTag,
			"volume-link-task-id": "task-id",
		},
	}
}

////////////////////////////////////////////////////////////////////////////////

func TestTransferPreparesPhysicalVolumes(t *testing.T) {
	for _, test := range []struct {
		name      string
		logicalID string
		physical  string
		dstCell   string
		targetID  string
	}{
		{"default-cell", "disk", "disk", "", "disk-copy"},
		{"reverse", "disk", "disk-copy", "source", "disk"},
		{"cross-cell", "disk", "disk", "target", "disk"},
		{"cross-cell-from-copy", "disk", "disk-copy", "target", "disk"},
		{"literal-suffix", "disk-copy", "disk-copy", "target", "disk-copy"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferTargetTest(t)
			e.task.request.LogicalDiskId = test.logicalID
			e.task.request.DstCellId = test.dstCell
			e.task.request.ZoneId = "zone-a"
			meta := &resources.DiskMeta{ZoneID: "source", CreatedAt: time.Now()}

			// NBS resolves the logical source. DM selects and saves the target.
			dstCell := test.dstCell
			if dstCell == "" {
				dstCell = meta.ZoneID
			}

			e.factory.On("HasClient", meta.ZoneID).Return(true)
			if dstCell != meta.ZoneID {
				e.factory.On("HasClient", dstCell).Return(true).Once()
			}

			e.factory.On("GetClient", e.ctx, meta.ZoneID).Return(e.client, nil).Once()
			source := nbs.DiskParams{
				DiskID:               test.physical,
				Kind:                 types.DiskKind_DISK_KIND_HDD,
				BlockSize:            8192,
				BlocksCount:          48,
				BaseDiskID:           "image-base",
				BaseDiskCheckpointID: "base-cp",
			}

			e.client.On("Describe", e.ctx, test.logicalID).Return(source, nil).Once()
			var saved []byte
			e.exec.On("SaveState", e.ctx).Run(func(mock.Arguments) {
				var err error
				saved, err = e.task.Save()
				require.NoError(t, err)
			}).Return(nil).Once()
			require.NoError(t, e.task.prepare(e.ctx, e.exec, meta))

			// Restarting uses the saved endpoints and geometry without another RPC.
			e.restart(t, saved)
			require.NoError(t, e.task.prepare(e.ctx, e.exec, meta))
			want := nbs.VolumeLink{
				LeaderDiskID:   test.physical,
				LeaderCellID:   "source",
				FollowerDiskID: test.targetID,
				FollowerCellID: dstCell,
			}
			require.Equal(t, want, e.task.volumeLink())
			require.Equal(t, source.Kind, e.task.state.Kind)
			require.Equal(t, source.BlockSize, e.task.state.BlockSize)
			require.Equal(t, source.BlocksCount, e.task.state.BlocksCount)
			require.Equal(t, source.BaseDiskID, e.task.state.SourceBaseDiskId)
			require.Equal(
				t,
				source.BaseDiskCheckpointID,
				e.task.state.SourceBaseDiskCheckpointId,
			)
		})
	}
}

func TestTransferRejectsInvalidTargetBeforeDescribe(t *testing.T) {
	for _, test := range []struct {
		name    string
		diskID  string
		dstCell string
		zone    string
		wantErr string
	}{
		{"literal-suffix", "disk-copy", "", "", "ending in -copy"},
		{"wrong-zone", "disk", "target", "zone-b", "zone"},
		{"cross-zone", "disk", "other", "", "same public zone"},
		{"unknown-cell", "disk", "missing", "", "not configured"},
		{"placement-group", "disk", "target", "", "placement-group"},
		{"deleting", "disk", "target", "", "not ready"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferTargetTest(t)
			e.task.request.LogicalDiskId = test.diskID
			e.task.request.DstCellId = test.dstCell
			e.task.request.ZoneId = test.zone
			meta := &resources.DiskMeta{ZoneID: "source", CreatedAt: time.Now()}

			// Each rejected request stops before any NBS volume is accessed.
			switch test.name {
			case "placement-group":
				meta.PlacementGroupID = "group"
			case "deleting":
				meta.DeleteTaskID = "delete-task"
			}

			e.factory.On("HasClient", meta.ZoneID).Return(true).Maybe()
			e.factory.On("HasClient", test.dstCell).
				Return(test.dstCell != "missing").Maybe()
			err := e.task.prepare(e.ctx, e.exec, meta)
			require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
			require.ErrorContains(t, err, test.wantErr)
			require.Nil(t, e.task.state.DstDisk)
		})
	}
}

func TestTransferReusesTargetAfterLostCreateReply(t *testing.T) {
	for _, test := range []struct {
		name      string
		sourceID  string
		dstCell   string
		targetID  string
		sourceTag string
	}{
		{"forward", "disk", "source", "disk-copy", "disk"},
		{"reverse", "disk-copy", "source", "disk", "disk-copy"},
		{"cross-cell", "disk-copy", "target", "disk", "source/disk-copy"},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTransferTargetTest(t)
			e.task.state.SrcDisk = &types.Disk{
				ZoneId: "source",
				DiskId: test.sourceID,
			}
			e.task.state.DstDisk = &types.Disk{
				ZoneId: test.dstCell,
				DiskId: test.targetID,
			}
			link := e.task.volumeLink()
			volume := ownedTransferTarget(test.sourceTag)
			e.task.state.SourceBaseDiskId = "image-base"
			e.task.state.SourceBaseDiskCheckpointId = "base-cp"
			if link.LeaderCellID == link.FollowerCellID {
				volume.BaseDiskID = "image-base"
				volume.BaseDiskCheckpointID = "base-cp"
			}

			e.task.state.BlockSize = volume.BlockSize
			e.task.state.BlocksCount = volume.BlocksCount
			e.exec.On("GetTaskID").Return("task-id")

			e.factory.On("GetClient", e.ctx, link.FollowerCellID).
				Return(e.client, nil).Twice()

			// A lost reply leaves the result of Create unknown to this worker.
			lostReply := errors.NewRetriableErrorf("lost create reply")
			e.expectCreateTarget(link, test.sourceTag).Return(lostReply).Once()
			err := e.task.ensureTarget(e.ctx, e.exec, link)
			require.ErrorIs(t, err, lostReply)
			require.False(t, e.task.state.TargetCreated)

			// The next worker finds the matching target and can reuse it.
			saved, err := e.task.Save()
			require.NoError(t, err)
			e.restart(t, saved)
			e.expectTargetRead(link).Return(volume, nil).Once()
			e.exec.On("SaveState", e.ctx).Return(nil).Once()
			err = e.task.ensureTarget(e.ctx, e.exec, e.task.volumeLink())
			require.NoError(t, err)
			require.True(t, e.task.state.TargetCreated)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 1)
		})
	}
}

func TestTransferChecksTargetAfterCreate(t *testing.T) {
	for _, field := range []string{
		"matching", "owner", "source", "kind", "block-size", "blocks-count",
		"base", "checkpoint", "standalone",
	} {
		t.Run(field, func(t *testing.T) {
			e := newTransferTargetTest(t)
			link := nbs.VolumeLink{
				LeaderDiskID:   "disk",
				LeaderCellID:   "source",
				FollowerDiskID: "disk-copy",
				FollowerCellID: "source",
			}
			e.exec.On("GetTaskID").Return("task-id").Once()

			e.factory.On("GetClient", e.ctx, link.FollowerCellID).
				Return(e.client, nil).Once()

			// An idempotent Create may have found someone else's target.
			volume := ownedTransferTarget("disk")
			volume.BaseDiskID = "image-base"
			volume.BaseDiskCheckpointID = "base-cp"
			e.task.state.SourceBaseDiskId = volume.BaseDiskID
			e.task.state.SourceBaseDiskCheckpointId = volume.BaseDiskCheckpointID
			e.task.state.BlockSize = volume.BlockSize
			e.task.state.BlocksCount = volume.BlocksCount
			switch field {
			case "matching":
				e.exec.On("SaveState", e.ctx).Return(nil).Once()
			case "owner":
				volume.Tags["volume-link-task-id"] = "other-task"
			case "source":
				volume.Tags["source-disk-id"] = "other/disk"
			case "kind":
				volume.MediaKind = core_protos.EStorageMediaKind_STORAGE_MEDIA_HDD
			case "block-size":
				volume.BlockSize *= 2
			case "base":
				volume.BaseDiskID = "different-base"
			case "checkpoint":
				volume.BaseDiskCheckpointID = "older-cp"
			case "standalone":
				volume.BaseDiskID = ""
				volume.BaseDiskCheckpointID = ""
			case "blocks-count":
				volume.BlocksCount++
			}

			// Confirm ownership and geometry from a fresh read of this exact ID.
			e.expectCreateTarget(link, "disk").Return(nil).Once()
			e.expectTargetRead(link).Return(volume, nil).Once()
			err := e.task.ensureTarget(e.ctx, e.exec, link)
			if field == "matching" {
				require.NoError(t, err)
				require.True(t, e.task.state.TargetCreated)
			} else {
				require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
				require.False(t, e.task.state.TargetCreated)
			}
		})
	}
}

func TestTransferChecksGenerationBeforeCreatingTarget(t *testing.T) {
	e := newTransferTargetTest(t)
	link := nbs.VolumeLink{
		LeaderDiskID:   "disk",
		LeaderCellID:   "source",
		FollowerDiskID: "disk",
		FollowerCellID: "target",
	}
	e.exec.On("GetTaskID").Return("task-id").Once()

	e.factory.On("GetClient", e.ctx, link.FollowerCellID).
		Return(e.client, nil).Once()

	// The adapter calls the state saver after reading the source, before Create.
	stale := errors.NewWrongGenerationError()
	e.exec.On("SaveState", e.ctx).Return(stale).Once()
	e.expectCreateTarget(link, "source/disk").Run(func(args mock.Arguments) {
		require.ErrorIs(t, args.Get(1).(func() error)(), stale)
	}).Return(stale).Once()

	err := e.task.ensureTarget(e.ctx, e.exec, link)
	require.ErrorIs(t, err, stale)
	require.False(t, e.task.state.TargetCreated)
}

func TestTransferRechecksStandaloneTargetUntilLinkCreation(t *testing.T) {
	e := newTransferTargetTest(t)
	link := nbs.VolumeLink{
		LeaderDiskID:   "disk",
		LeaderCellID:   "source",
		FollowerDiskID: "disk",
		FollowerCellID: "target",
	}
	volume := ownedTransferTarget("source/disk")
	volume.BaseDiskID = "unexpected-base"
	volume.BaseDiskCheckpointID = "checkpoint"
	e.task.state.BlockSize = volume.BlockSize
	e.task.state.BlocksCount = volume.BlocksCount
	e.task.state.TargetCreated = true

	// Before link creation even a previously accepted target must still match.
	e.exec.On("GetTaskID").Return("task-id").Once()
	e.factory.On("GetClient", e.ctx, link.FollowerCellID).Return(e.client, nil)
	e.expectTargetRead(link).Return(volume, nil).Once()
	err := e.task.ensureTarget(e.ctx, e.exec, link)
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(t, err, "unexpected-base")

	// NBS can already be changing the follower after the create-link intent.
	e.task.state.LinkCreationStarted = true
	require.NoError(t, e.task.ensureTarget(e.ctx, e.exec, link))
	e.factory.AssertNumberOfCalls(t, "GetClient", 1)
}

func TestTransferChecksExistingTargetBeforeLinkRetry(t *testing.T) {
	e := newTransferTargetTest(t)
	link := nbs.VolumeLink{
		LeaderDiskID:   "disk",
		LeaderCellID:   "source",
		FollowerDiskID: "disk",
		FollowerCellID: "target",
	}
	e.task.state.LinkCreationStarted = true
	e.task.state.TargetCreated = true

	// A replacement follower can refer to the same source but have a new owner.
	volume := ownedTransferTarget("source/disk")
	e.task.state.BlockSize = volume.BlockSize
	e.task.state.BlocksCount = volume.BlocksCount
	volume.Tags["volume-link-task-id"] = "other-task"
	e.expectTargetRead(link).Return(volume, nil).Once()
	err := e.task.checkExistingTarget(e.ctx, e.client, link, "task-id")
	require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
	require.ErrorContains(
		t,
		err,
		`source-disk-id expected "source/disk", got "source/disk"`,
	)
	require.ErrorContains(
		t,
		err,
		`volume-link-task-id expected "task-id", got "other-task"`,
	)

	// A missing follower must reach the caller as NotFound for recovery.
	notFound := &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
	e.expectTargetRead(link).Return(nbs.VolumeInfo{}, notFound).Once()
	err = e.task.checkExistingTarget(e.ctx, e.client, link, "task-id")
	require.ErrorIs(t, err, notFound)
}
