package admin

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes"
	"github.com/stretchr/testify/require"
	grpc_codes "google.golang.org/grpc/codes"
	grpc_status "google.golang.org/grpc/status"

	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	nc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	sc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

func TestRestoreDisksCells(t *testing.T) {
	config := &sc.ServerConfig{
		NbsConfig: &nc.ClientConfig{
			Zones: map[string]*nc.Zone{
				"a": {},
				"b": {},
				"c": {},
			},
		},
		DisabledZonesConfig: &sc.DisabledZonesConfig{
			Zones: []string{
				"zone",
			},
		},
		CellsConfig: &cells_config.CellsConfig{
			Cells: map[string]*cells_config.ZoneCells{
				"zone": {
					Cells: []string{
						"c",
					},
				},
			},
		},
	}

	cells, err := selectEnabledCells(config, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, cells)
	cells, err = selectEnabledCells(config, []string{"b", "b"})

	require.NoError(t, err)
	require.Equal(t, []string{"b"}, cells)
	_, err = selectEnabledCells(config, []string{"c"})

	require.ErrorContains(t, err, "disabled")
	_, err = selectEnabledCells(config, []string{"missing"})

	require.ErrorContains(t, err, "unknown")
}

type restoreDisksScheduler struct {
	tasks.Scheduler
	scheduled, polled      []string
	failSchedule, failTask string
}

func (s *restoreDisksScheduler) ScheduleTask(
	_ context.Context,
	kind, description string,
	request proto.Message,
) (string, error) {

	cell := request.(*protos.RestoreDisksRequest).CellId
	s.scheduled = append(s.scheduled, cell)
	if cell == s.failSchedule {
		return "", fmt.Errorf("schedule failed")
	}

	return cell, nil
}

func (s *restoreDisksScheduler) WaitOperation(
	ctx context.Context,
	id string,
	callback func(context.Context, *disk_manager.Operation) error,
) (*disk_manager.Operation, error) {

	// Every task is scheduled before waiting begins.
	if len(s.scheduled) != 3 {
		panic("wait started before scheduling finished")
	}

	s.polled = append(s.polled, id)
	op := &disk_manager.Operation{Done: true}

	if id == s.failTask {
		op.Result = &disk_manager.Operation_Error{
			Error: grpc_status.New(grpc_codes.Internal, "failed").Proto(),
		}
	} else {
		response, err := ptypes.MarshalAny(&protos.RestoreDisksResponse{})

		if err != nil {
			return nil, err
		}

		op.Result = &disk_manager.Operation_Response{Response: response}
	}

	return op, nil
}

func TestRestoreDisksAdminWaitsAll(t *testing.T) {
	for _, scheduleFailure := range []string{"", "b"} {
		scheduler := &restoreDisksScheduler{
			failSchedule: scheduleFailure,
			failTask:     "a",
		}

		c := &restoreDisksCmd{
			commandWithScheduler: commandWithScheduler{
				ctx: logging.SetLogger(
					context.Background(),
					logging.NewStderrLogger(logging.InfoLevel),
				),
				scheduler: scheduler,
			},
			sync:       true,
			waitClient: scheduler,
		}

		var out bytes.Buffer
		require.Error(t, c.scheduleAndWait([]string{"a", "b", "c"}, &out))
		require.Contains(t, scheduler.polled, "a")
		require.Contains(t, scheduler.polled, "c")
		if scheduleFailure == "" {
			require.Contains(t, scheduler.polled, "b")
		}
	}
}

func TestRestoreDisksAdminAsync(t *testing.T) {
	scheduler := &restoreDisksScheduler{}

	c := &restoreDisksCmd{
		commandWithScheduler: commandWithScheduler{
			ctx: logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.InfoLevel),
			),
			scheduler: scheduler,
		},
	}

	var out bytes.Buffer
	require.NoError(t, c.scheduleAndWait([]string{"a", "b", "c"}, &out))
	require.Empty(t, scheduler.polled)
	private := newPrivateCmd(nil, nil)
	cmd, _, err := private.Find([]string{"schedule-restore-disks"})

	require.NoError(t, err)
	require.Same(t, private, cmd.Parent())
	require.NotNil(t, cmd.Flags().Lookup("retry"))
	require.Equal(t, "false", cmd.Flags().Lookup("retry").DefValue)
}

type retryRestoreScheduler struct {
	tasks.Scheduler
	attempts map[string]int
	outcomes map[string]*disk_manager.Operation
	waited   []string
	cancel   context.CancelFunc
}

func (s *retryRestoreScheduler) ScheduleTask(
	ctx context.Context,
	kind, description string,
	request proto.Message,
) (string, error) {

	cell := request.(*protos.RestoreDisksRequest).CellId
	s.attempts[cell]++
	if cell == "c" && s.attempts[cell] == 1 {
		return "", fmt.Errorf("temporary scheduling failure")
	}

	return fmt.Sprintf("%s-%d", cell, s.attempts[cell]), nil
}

func (s *retryRestoreScheduler) WaitOperation(
	ctx context.Context,
	id string,
	callback func(context.Context, *disk_manager.Operation) error,
) (*disk_manager.Operation, error) {

	s.waited = append(s.waited, id)
	if s.cancel != nil {
		s.cancel()
		return nil, ctx.Err()
	}

	if op, ok := s.outcomes[id]; ok {
		return op, nil
	}

	data, err := ptypes.MarshalAny(&protos.RestoreDisksResponse{})

	if err != nil {
		return nil, err
	}

	return &disk_manager.Operation{
		Done:   true,
		Result: &disk_manager.Operation_Response{Response: data},
	}, nil
}

func TestRestoreDisksAdminRetriesOnlyFailedCells(t *testing.T) {
	failed, err := ptypes.MarshalAny(
		&protos.RestoreDisksResponse{
			FailedDiskIds: []string{"disk"},
		},
	)

	require.NoError(t, err)
	truncated, err := ptypes.MarshalAny(
		&protos.RestoreDisksResponse{
			FailedDiskIdsTruncated: true,
		},
	)

	require.NoError(t, err)
	unresolved, err := ptypes.MarshalAny(
		&protos.RestoreDisksResponse{UnresolvedBaseDiskIds: []string{"base"}},
	)
	require.NoError(t, err)
	unresolvedTruncated, err := ptypes.MarshalAny(
		&protos.RestoreDisksResponse{UnresolvedBaseDiskIdsTruncated: true},
	)
	require.NoError(t, err)
	scheduler := &retryRestoreScheduler{
		attempts: make(map[string]int),
		outcomes: map[string]*disk_manager.Operation{
			"a-1": {
				Done: true,
				Result: &disk_manager.Operation_Error{
					Error: grpc_status.New(
						grpc_codes.Internal,
						"restore failed",
					).Proto(),
				},
			},
			"a-2": {
				Done:   true,
				Result: &disk_manager.Operation_Response{Response: failed},
			},
			"a-4": {
				Done:   true,
				Result: &disk_manager.Operation_Response{Response: unresolved},
			},
			"a-5": {
				Done: true,
				Result: &disk_manager.Operation_Response{
					Response: unresolvedTruncated,
				},
			},
			"a-3": {
				Done:   true,
				Result: &disk_manager.Operation_Response{Response: truncated},
			},
		},
	}

	c := &restoreDisksCmd{
		commandWithScheduler: commandWithScheduler{
			ctx: logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.InfoLevel),
			),
			scheduler: scheduler,
		},
		waitClient: scheduler,
		retry:      true,
	}

	var out bytes.Buffer
	require.NoError(t, c.scheduleAndWait([]string{"a", "b", "c"}, &out))
	require.Equal(
		t,
		map[string]int{"a": 6, "b": 1, "c": 2},
		scheduler.attempts,
	)
	require.ElementsMatch(
		t,
		[]string{"a-1", "b-1", "a-2", "c-2", "a-3", "a-4", "a-5", "a-6"},
		scheduler.waited,
	)
	require.Contains(t, out.String(), "Cell: a Task: a-6")
}

func TestRestoreDisksAdminRetryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(
		logging.SetLogger(
			context.Background(),
			logging.NewStderrLogger(logging.InfoLevel),
		),
	)
	defer cancel()
	scheduler := &retryRestoreScheduler{
		attempts: make(map[string]int),
		cancel:   cancel,
	}

	c := &restoreDisksCmd{
		commandWithScheduler: commandWithScheduler{
			ctx:       ctx,
			scheduler: scheduler,
		},
		waitClient: scheduler,
		retry:      true,
	}

	var out bytes.Buffer
	require.ErrorIs(
		t,
		c.scheduleAndWait([]string{"a"}, &out),
		context.Canceled,
	)
	require.Equal(t, map[string]int{"a": 1}, scheduler.attempts)
}

func TestRestoreDisksAdminReportsUnresolvedBases(t *testing.T) {
	for _, response := range []*protos.RestoreDisksResponse{
		{UnresolvedBaseDiskIds: []string{"base"}},
		{UnresolvedBaseDiskIdsTruncated: true},
	} {
		data, err := ptypes.MarshalAny(response)
		require.NoError(t, err)
		scheduler := &retryRestoreScheduler{
			attempts: make(map[string]int),
			outcomes: map[string]*disk_manager.Operation{
				"a-1": {
					Done:   true,
					Result: &disk_manager.Operation_Response{Response: data},
				},
			},
		}

		c := &restoreDisksCmd{
			commandWithScheduler: commandWithScheduler{
				ctx: logging.SetLogger(
					context.Background(),
					logging.NewStderrLogger(logging.InfoLevel),
				),
				scheduler: scheduler,
			},
			waitClient: scheduler,
			sync:       true,
		}

		var out bytes.Buffer
		require.ErrorContains(
			t,
			c.scheduleAndWait(
				[]string{
					"a",
				},
				&out,
			),
			"unresolved bases",
		)
		require.Equal(t, map[string]int{"a": 1}, scheduler.attempts)
	}
}
