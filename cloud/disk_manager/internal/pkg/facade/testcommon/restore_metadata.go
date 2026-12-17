package testcommon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func RunBackupMetadataTaskAndWait(
	t *testing.T,
	ctx context.Context,
	taskType string,
	request proto.Message,
) {

	scheduler := newScheduler(t, ctx)
	taskID, err := scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(ctx, t.Name()+time.Now().String()),
		taskType,
		"",
		request,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		scheduler.WaitTaskEndedWithTimeout(
			ctx,
			taskID,
			5*time.Minute,
		),
	)
	require.NoError(t, scheduler.GetTaskError(ctx, taskID))
}

func DeleteResourceMetadata(
	t *testing.T,
	ctx context.Context,
	image bool,
	id string,
) {

	db := newYDB(t, ctx)
	defer db.Close(ctx)
	path := "snapshots"
	table := "snapshots"
	if image {
		path = "images"
		table = "images"
	}

	err := db.Execute(
		ctx,
		func(ctx context.Context, session *persistence.Session) error {
			_, err := session.ExecuteRW(
				ctx,
				fmt.Sprintf(
					`
				--!syntax_v1
				pragma TablePathPrefix = "%v";
				declare $id as Utf8;
				delete from %v where id = $id;
			`,
					db.AbsolutePath(path),
					table,
				),
				persistence.ValueParam("$id", persistence.UTF8Value(id)),
			)
			return err
		},
	)
	require.NoError(t, err)
}
