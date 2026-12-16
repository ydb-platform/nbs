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
			state: &protos.TransferVolumeViaLinkTaskState{
				Step: protos.TransferStep_PrepareTarget,
			},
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
		poolStorage:  e.task.poolStorage,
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
	baseDiskID string,
	checkpointID string,
) *mock.Call {

	notFound := &nbs_client.ClientError{Code: nbs_client.E_NOT_FOUND}
	e.expectTargetRead(link).Return(nbs.DiskParams{}, notFound).Once()
	e.factory.On(
		"GetMultiZoneClient",
		link.LeaderCellID,
		link.FollowerCellID,
	).Return(e.pair, nil).Once()

	tags := "source-disk-id=" + sourceTag + ",volume-link-task-id=task-id"
	params := nbs.VolumeLinkTargetParams{
		Tags:                 tags,
		BaseDiskID:           baseDiskID,
		BaseDiskCheckpointID: checkpointID,
	}

	return e.pair.On("CreateVolumeLinkTarget", e.ctx, mock.Anything, link, params)
}

func ownedTransferTarget(sourceTag string) nbs.DiskParams {
	return nbs.DiskParams{
		Kind:        types.DiskKind_DISK_KIND_SSD,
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

			// NBS resolves the logical source. DM chooses the physical target.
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
				DiskID:      test.physical,
				Kind:        types.DiskKind_DISK_KIND_HDD,
				BlockSize:   8192,
				BlocksCount: 48,
			}

			e.client.On("Describe", e.ctx, test.logicalID).Return(source, nil).Once()
			require.NoError(t, e.task.prepare(e.ctx, e.exec, meta))

			// A checkpoint preserves both endpoints and geometry across restarts.
			saved, err := e.task.Save()
			require.NoError(t, err)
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
			volume.BaseDiskID = "image-base"
			if link.LeaderCellID != link.FollowerCellID {
				volume.BaseDiskID = "remote-base"
			}

			e.task.state.TargetBaseDiskId = volume.BaseDiskID
			volume.BaseDiskCheckpointID = "base-cp"

			e.task.state.BlockSize = volume.BlockSize
			e.task.state.BlocksCount = volume.BlocksCount
			e.exec.On("GetTaskID").Return("task-id")

			e.factory.On("GetClient", e.ctx, link.FollowerCellID).
				Return(e.client, nil).Twice()

			// A lost reply leaves the result of Create unknown to this worker.
			lostReply := errors.NewRetriableErrorf("lost create reply")
			e.expectCreateTarget(
				link,
				test.sourceTag,
				volume.BaseDiskID,
				volume.BaseDiskCheckpointID,
			).Return(lostReply).Once()
			err := e.task.ensureTarget(e.ctx, e.exec, link)
			require.ErrorIs(t, err, lostReply)

			// The next worker finds the matching target and can reuse it.
			saved, err := e.task.Save()
			require.NoError(t, err)
			e.restart(t, saved)
			e.expectTargetRead(link).Return(volume, nil).Once()
			err = e.task.ensureTarget(e.ctx, e.exec, e.task.volumeLink())
			require.NoError(t, err)
			e.pair.AssertNumberOfCalls(t, "CreateVolumeLinkTarget", 1)
		})
	}
}

func TestTransferValidatesTargetBeforeLink(t *testing.T) {
	for _, field := range []string{
		"matching", "owner", "source", "kind", "block-size", "blocks-count",
		"base", "checkpoint", "standalone", "unexpected-base",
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
			e.task.state.TargetBaseDiskId = volume.BaseDiskID
			e.task.state.SourceBaseDiskCheckpointId = volume.BaseDiskCheckpointID
			e.task.state.BlockSize = volume.BlockSize
			e.task.state.BlocksCount = volume.BlocksCount
			switch field {
			case "owner":
				volume.Tags["volume-link-task-id"] = "other-task"
			case "source":
				volume.Tags["source-disk-id"] = "other/disk"
			case "kind":
				volume.Kind = types.DiskKind_DISK_KIND_HDD
			case "block-size":
				volume.BlockSize *= 2
			case "base":
				volume.BaseDiskID = "different-base"
			case "checkpoint":
				volume.BaseDiskCheckpointID = "older-cp"
			case "standalone":
				volume.BaseDiskID = ""
				volume.BaseDiskCheckpointID = ""
			case "unexpected-base":
				// A standalone source must not adopt an existing overlay.
				e.task.state.SourceBaseDiskId = ""
				e.task.state.TargetBaseDiskId = ""
				e.task.state.SourceBaseDiskCheckpointId = ""
			case "blocks-count":
				volume.BlocksCount++
			}

			// Confirm ownership and geometry from a fresh read of this exact ID.
			if field != "unexpected-base" {
				e.expectCreateTarget(link, "disk", "image-base", "base-cp").
					Return(nil).Once()
			}

			e.expectTargetRead(link).Return(volume, nil).Once()
			err := e.task.ensureTarget(e.ctx, e.exec, link)
			if field == "matching" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errors.NewEmptyNonRetriableError())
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
	create := e.expectCreateTarget(link, "source/disk", "", "")
	create.Run(func(args mock.Arguments) {
		require.ErrorIs(t, args.Get(1).(func() error)(), stale)
	}).Return(stale).Once()

	err := e.task.ensureTarget(e.ctx, e.exec, link)
	require.ErrorIs(t, err, stale)
}
