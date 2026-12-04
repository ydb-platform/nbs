package dataplane

import (
	"context"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	nbs_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	nbs_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	storage_mocks "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage/mocks"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

type createSnapshotFromDiskTest struct {
	t          *testing.T
	ctx        context.Context
	storage    *storage_mocks.StorageMock
	nbsFactory *nbs_mocks.FactoryMock
	nbsClient  *nbs_mocks.ClientMock
	execCtx    *tasks_mocks.ExecutionContextMock
	task       *createSnapshotFromDiskTask
}

func newCreateSnapshotFromDiskTest(
	t *testing.T,
	zoneID string,
	useProxy bool,
	state *protos.CreateSnapshotFromDiskTaskState,
) *createSnapshotFromDiskTest {

	t.Helper()

	f := &createSnapshotFromDiskTest{
		t:          t,
		ctx:        newContext(),
		storage:    storage_mocks.NewStorageMock(),
		nbsFactory: nbs_mocks.NewFactoryMock(),
		nbsClient:  nbs_mocks.NewClientMock(),
		execCtx:    tasks_mocks.NewExecutionContextMock(),
	}
	f.task = &createSnapshotFromDiskTask{
		config:                   &config.DataplaneConfig{},
		proxyOverlayDiskIDPrefix: "proxy-",
		storage:                  f.storage,
		nbsFactory:               f.nbsFactory,
	}
	mocks := []*mock.Mock{
		&f.storage.Mock,
		&f.nbsFactory.Mock,
		&f.nbsClient.Mock,
		&f.execCtx.Mock,
	}

	for _, m := range mocks {
		m.Test(t)

		t.Cleanup(func() { m.AssertExpectations(t) })
	}

	request, err := proto.Marshal(&protos.CreateSnapshotFromDiskRequest{
		SrcDisk:             &types.Disk{DiskId: "disk", ZoneId: zoneID},
		SrcDiskCheckpointId: "checkpoint",
		DstSnapshotId:       "snapshot",
		UseProxyOverlayDisk: useProxy,
	})
	require.NoError(t, err)

	stateBytes, err := proto.Marshal(state)
	require.NoError(t, err)

	require.NoError(t, f.task.Load(request, stateBytes))

	return f
}

func (f *createSnapshotFromDiskTest) checkSnapshotBlockSize(
	requestBlockSize uint32,
) {

	f.t.Helper()

	f.task.request.BlockSize = requestBlockSize
	f.execCtx.On("GetTaskID").Return("create").Twice()

	if requestBlockSize == 0 {
		f.storage.On("GetSnapshotMeta", f.ctx, "snapshot").
			Return((*storage.SnapshotMeta)(nil), nil).Once()
		f.nbsFactory.On("GetClient", f.ctx, "zone").
			Return(f.nbsClient, nil).Once()
		f.nbsClient.On("Describe", f.ctx, "disk").
			Return(nbs_client.DiskParams{BlockSize: 8192}, nil).Once()
	}

	f.storage.On(
		"CreateSnapshot",
		f.ctx,
		storage.SnapshotMeta{
			BlockSize:    8192,
			ID:           "snapshot",
			Disk:         f.task.request.SrcDisk,
			CheckpointID: "checkpoint",
			CreateTaskID: "create",
		},
	).Return((*storage.SnapshotMeta)(nil), assert.AnError).Once()

	// Stop at CreateSnapshot to check the block size passed to storage.
	err := f.task.run(f.ctx, f.execCtx)
	require.ErrorIs(f.t, err, assert.AnError)
}

////////////////////////////////////////////////////////////////////////////////

func TestCreateSnapshotFromDiskBlockSize(t *testing.T) {
	testCases := []struct {
		name             string
		requestBlockSize uint32
	}{
		{name: "block size from disk"},
		{name: "block size from request", requestBlockSize: 8192},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			f := newCreateSnapshotFromDiskTest(
				t,
				"zone",
				false, // useProxy
				&protos.CreateSnapshotFromDiskTaskState{},
			)

			f.checkSnapshotBlockSize(testCase.requestBlockSize)
		})
	}
}
