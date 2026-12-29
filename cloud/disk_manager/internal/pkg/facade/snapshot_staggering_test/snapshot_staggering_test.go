package tests

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/stretchr/testify/require"
	api "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/facade/testcommon"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/client"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
	"google.golang.org/grpc/codes"
)

const (
	zoneID = "zone-a"
	// A small replicated SSD keeps its checkpoint after successful creation.
	diskSize = 4 << 20 // 4 MiB
	// Bound RPC retries and allow for disk creation, promotion and transfer.
	testTimeout = 5 * time.Minute
)

type snapshotCase struct {
	key, snapshotID string
	offset          time.Duration
}

func (c snapshotCase) disk() *api.DiskId {
	return &api.DiskId{ZoneId: zoneID, DiskId: c.snapshotID + "-disk"}
}

func (c snapshotCase) createDisk(t *testing.T, ctx context.Context, dm client.Client) {
	t.Helper()
	op, err := dm.CreateDisk(testcommon.GetRequestContext(t, ctx), &api.CreateDiskRequest{
		Src:    &api.CreateDiskRequest_SrcEmpty{SrcEmpty: &empty.Empty{}},
		DiskId: c.disk(),
		Kind:   api.DiskKind_DISK_KIND_SSD,
		Size:   diskSize,
	})
	require.NoError(t, err)
	require.NoError(t, internal_client.WaitOperation(ctx, dm, op.Id))
}

type createResult struct {
	op  *api.Operation
	err error
}

func (c snapshotCase) submit(ctx context.Context, dm client.Client, requestID string) <-chan createResult {
	// Start each RPC from the base context. The header setters append values.
	ctx = headers.SetOutgoingIdempotencyKey(ctx, c.key)
	ctx = headers.SetOutgoingRequestID(ctx, requestID)
	result := make(chan createResult, 1)
	go func() {
		op, err := dm.CreateSnapshot(ctx, &api.CreateSnapshotRequest{
			Src:        c.disk(),
			SnapshotId: c.snapshotID,
			FolderId:   "folder",
		})
		result <- createResult{op, err}
	}()
	return result
}

func (c snapshotCase) requirePending(
	t *testing.T,
	ctx context.Context,
	store storage.Storage,
	result createResult,
) storage.TaskState {
	t.Helper()
	require.NoError(t, result.err)
	require.NotEmpty(t, result.op.GetId())
	require.False(t, result.op.Done)
	require.Nil(t, result.op.Result)
	state, err := store.GetTask(ctx, result.op.Id)
	require.NoError(t, err)
	require.Equal(t, storage.TaskStatusReadyToRunDelayed, state.Status)
	require.Zero(t, state.FirstRunStartedAt)
	require.False(t, state.ReceivedAt.IsZero())
	require.True(t, time.Now().Before(state.AvailableAt))
	// Receipt is truncated and the deadline rounded up. Each can add less
	// than one microsecond to the difference between persisted timestamps.
	const precisionBound = 2 * time.Microsecond
	excess := state.AvailableAt.Sub(state.ReceivedAt) - c.offset
	require.GreaterOrEqual(t, excess, time.Duration(0))
	require.Less(t, excess, precisionBound)
	return state
}

func TestSnapshotStaggeringAcrossDiskManagers(t *testing.T) {
	ctx, cancel := context.WithTimeout(testcommon.NewContext(), testTimeout)
	defer cancel()
	ports := strings.Split(os.Getenv("DISK_MANAGER_RECIPE_DISK_MANAGER_PORTS"), ",")
	require.Len(t, ports, 2)
	require.NotEmpty(t, ports[0])
	require.NotEmpty(t, ports[1])
	require.NotEqual(t, ports[0], ports[1])
	first, err := testcommon.NewClientWithPort(ctx, ports[0])
	require.NoError(t, err)
	defer first.Close()
	second, err := testcommon.NewClientWithPort(ctx, ports[1])
	require.NoError(t, err)
	defer second.Close()
	store := testcommon.NewTaskStorage(t, ctx)

	// These keys leave time to cancel and replay without waiting five minutes.
	// Prefix key, snapshot ID, zone and disk ID with their uint64 big-endian
	// byte lengths. Read the first eight SHA-256 bytes as a big-endian uint64
	// and take the remainder modulo five minutes in nanoseconds.
	const (
		successKey    = "jitter-success-19"
		successID     = "TestStagger-success"
		successOffset = 37_154_097_356 * time.Nanosecond
		cancelKey     = "jitter-cancel-48"
		cancelID      = "TestStagger-cancel"
		cancelOffset  = 25_727_249_079 * time.Nanosecond
	)
	success := snapshotCase{successKey, successID, successOffset}
	toCancel := snapshotCase{cancelKey, cancelID, cancelOffset}
	success.createDisk(t, ctx, first)
	toCancel.createDisk(t, ctx, second)

	checkQueue := func(total uint64) {
		t.Helper()
		stats, err := store.GetDelayedTaskStats(ctx, time.Now())
		require.NoError(t, err)
		require.Equal(t, total, stats.Total)
	}
	noChild := func(parentID string) {
		t.Helper()
		key := parentID + "_run"
		_, err := store.GetTaskByIdempotencyKey(ctx, key, "")
		var missing *errors.NotFoundError
		require.ErrorAs(t, err, &missing)
		require.Equal(t, key, missing.IdempotencyKey)
	}

	create := success.submit(ctx, first, "create")
	other := toCancel.submit(ctx, second, "cancel-before-start")
	parent := success.requirePending(t, ctx, store, <-create)
	pending := toCancel.requirePending(t, ctx, store, <-other)
	require.NotEqual(t, parent.ID, pending.ID)
	checkQueue(2)
	noChild(parent.ID)
	noChild(pending.ID)
	testcommon.RequireCheckpointsDoNotExist(t, ctx, success.disk().DiskId)
	testcommon.RequireCheckpointsDoNotExist(t, ctx, toCancel.disk().DiskId)

	// Here a successful creation is a failure, unlike cancellation racing
	// with completion in the ordinary snapshot service tests.
	cancelCtx, stop := context.WithDeadline(ctx, pending.AvailableAt)
	defer stop()
	op, err := first.CancelOperation(testcommon.GetRequestContext(t, cancelCtx),
		&api.CancelOperationRequest{OperationId: pending.ID})
	require.NoError(t, err)
	require.Equal(t, pending.ID, op.GetId())
	require.True(t, op.Done)
	require.IsType(t, &api.Operation_Error{}, op.Result)
	require.Equal(t, codes.Canceled, codes.Code(op.GetError().GetCode()))
	checkQueue(1)
	cancelled, err := store.GetTask(ctx, pending.ID)
	require.NoError(t, err)
	require.False(t, cancelled.CancelRequestedAt.IsZero())
	require.True(t, cancelled.CancelRequestedAt.Before(pending.AvailableAt))

	replay := success.requirePending(t, ctx, store, <-success.submit(ctx, second, "replay"))
	require.Equal(t, parent.ID, replay.ID)
	require.Equal(t, parent.CreatedAt, replay.CreatedAt)
	require.Equal(t, parent.ReceivedAt, replay.ReceivedAt)
	require.Equal(t, parent.AvailableAt, replay.AvailableAt)
	checkQueue(1)

	var response api.CreateSnapshotResponse
	require.NoError(t, internal_client.WaitResponse(ctx, second, parent.ID, &response))
	require.EqualValues(t, diskSize, response.Size)
	finished, err := store.GetTask(ctx, parent.ID)
	require.NoError(t, err)
	require.False(t, finished.FirstRunStartedAt.Before(parent.AvailableAt))
	testcommon.RequireCheckpoint(t, ctx, success.disk().DiskId, successID)
	child, err := store.GetTaskByIdempotencyKey(ctx, parent.ID+"_run", "")
	require.NoError(t, err)
	require.Equal(t, "dataplane.CreateSnapshotFromDisk", child.TaskType)
	require.Zero(t, child.ReceivedAt)
	require.Zero(t, child.AvailableAt)

	// Cleanup is asynchronous and may contact NBS. Check for resurrection
	// only after both deadlines have elapsed.
	require.Eventually(t, func() bool {
		state, err := store.GetTask(ctx, pending.ID)
		return err == nil && state.Status == storage.TaskStatusCancelled &&
			!time.Now().Before(pending.AvailableAt)
	}, time.Minute, time.Second)
	cancelled, err = store.GetTask(ctx, pending.ID)
	require.NoError(t, err)
	require.Zero(t, cancelled.FirstRunStartedAt)
	noChild(pending.ID)
	checkQueue(0)
}
