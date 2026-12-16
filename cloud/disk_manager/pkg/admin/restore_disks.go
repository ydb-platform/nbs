package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/spf13/cobra"

	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	cc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	sc "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/protos"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

type restoreDisksCmd struct {
	commandWithScheduler
	cells      []string
	sync       bool
	waitClient internal_client.WaitableClient
	retry      bool
}

func selectEnabledCells(
	config *sc.ServerConfig,
	cells []string,
) ([]string, error) {

	disabled := make(map[string]bool)
	for _, zone := range config.GetDisabledZonesConfig().GetZones() {
		disabled[zone] = true
		for _, cell := range config.GetCellsConfig().
			GetCells()[zone].GetCells() {
			disabled[cell] = true
		}
	}

	clients := config.GetNbsConfig().GetZones()
	if len(cells) == 0 {
		for cell := range clients {
			if !disabled[cell] {
				cells = append(cells, cell)
			}
		}
	}

	selected := make(map[string]bool)
	for _, cell := range cells {
		if _, ok := clients[cell]; !ok {
			return nil, fmt.Errorf("unknown NBS cell %q", cell)
		}

		if disabled[cell] {
			return nil, fmt.Errorf("cell %q is disabled", cell)
		}

		selected[cell] = true
	}

	result := make([]string, 0, len(selected))
	for cell := range selected {
		result = append(result, cell)
	}

	sort.Strings(result)
	if len(result) == 0 {
		return nil, fmt.Errorf("no enabled NBS cells")
	}

	return result, nil
}

func (c *restoreDisksCmd) run() error {
	cells, err := selectEnabledCells(c.serverConfig, c.cells)
	if err != nil {
		return err
	}

	registry := tasks.NewRegistry()
	if err = registry.Register(
		"disks.RestoreDisks",
		func() tasks.Task {
			return &restoreDisksDescriptor{}
		},
	); err != nil {
		return err
	}

	if err = c.initWithRegistry(registry); err != nil {
		return err
	}

	defer c.close()
	ctx, stop := signal.NotifyContext(c.ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	c.ctx = ctx
	if c.sync || c.retry {
		client, err := internal_client.NewClient(ctx, c.clientConfig)
		if err != nil {
			return err
		}

		defer client.Close()

		c.waitClient = client
	}

	return c.scheduleAndWait(cells, os.Stdout)
}

func (c *restoreDisksCmd) scheduleAndWait(
	cells []string,
	output io.Writer,
) error {

	for len(cells) != 0 {
		if err := c.ctx.Err(); err != nil {
			return err
		}

		pending := make(map[string]string)
		var failures []error
		var retryCells []string
		// Try scheduling every cell before waiting for task results.
		// A scheduling error for one cell does not skip the remaining cells.
		for _, cell := range cells {
			id, err := c.scheduler.ScheduleTask(
				headers.SetIncomingIdempotencyKey(c.ctx, generateID()),
				"disks.RestoreDisks",
				"",
				&protos.RestoreDisksRequest{CellId: cell},
			)
			if err != nil {
				failures = append(
					failures,
					fmt.Errorf(
						"schedule cell %s: %w",
						cell,
						err,
					),
				)
				retryCells = append(retryCells, cell)
				continue
			}

			pending[id] = cell
			if _, err = fmt.Fprintf(
				output,
				"Cell: %s Task: %s\n",
				cell,
				id,
			); err != nil {
				return err
			}
		}

		if c.sync || c.retry {
			for id, cell := range pending {
				response := &protos.RestoreDisksResponse{}

				err := internal_client.WaitResponse(
					c.ctx,
					c.waitClient,
					id,
					response,
				)
				if c.ctx.Err() != nil {
					return c.ctx.Err()
				}

				if err != nil {
					failures = append(
						failures,
						fmt.Errorf(
							"cell %s: %w",
							cell,
							err,
						),
					)
					retryCells = append(retryCells, cell)
					continue
				}

				data, err := json.Marshal(response)
				if err != nil {
					return err
				}

				if _, err = fmt.Fprintf(
					output,
					"Cell: %s Result: %s\n",
					cell,
					data,
				); err != nil {
					return err
				}

				if len(response.FailedDiskIds) != 0 ||
					response.FailedDiskIdsTruncated ||
					len(response.UnresolvedBaseDiskIds) != 0 ||
					response.UnresolvedBaseDiskIdsTruncated {
					failures = append(
						failures,
						fmt.Errorf(
							"cell %s completed with failed disks or "+
								"unresolved bases; see result",
							cell,
						),
					)
					retryCells = append(retryCells, cell)
				}
			}
		}

		if !c.retry || len(retryCells) == 0 {
			return errors.Join(failures...)
		}

		for _, err := range failures {
			logging.Warn(c.ctx, "Retrying disk restoration: %v", err)
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return c.ctx.Err()
		case <-timer.C:
		}

		cells = retryCells
	}

	return nil
}

func newRestoreDisksCmd(
	clientConfig *cc.ClientConfig,
	serverConfig *sc.ServerConfig,
) *cobra.Command {

	c := &restoreDisksCmd{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig,
			serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:   "schedule-restore-disks",
		Short: "Restore disk metadata from NBS",
		Long: "Restore disk metadata from NBS. " +
			"Requires quiesced lifecycle, snapshot, migration and pool " +
			"maintenance tasks. Incremental snapshot metadata must be " +
			"reconciled separately before resuming operations.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringSliceVar(
		&c.cells,
		"cell-ids",
		nil,
		"NBS cells; defaults to all enabled configured cells",
	)
	cmd.Flags().BoolVar(
		&c.sync,
		"sync",
		false,
		"Wait for all scheduled tasks and print recovery results",
	)
	cmd.Flags().BoolVar(
		&c.retry,
		"retry",
		false,
		"Schedule new tasks until all cells succeed; implies --sync",
	)
	return cmd
}

type restoreDisksDescriptor struct {
	tasks.Task
	state *protos.RestoreDisksTaskState
}

func (d *restoreDisksDescriptor) Load(request, state []byte) error {
	if err := proto.Unmarshal(
		request,
		&protos.RestoreDisksRequest{},
	); err != nil {
		return err
	}

	d.state = &protos.RestoreDisksTaskState{}

	return proto.Unmarshal(state, d.state)
}

func (d *restoreDisksDescriptor) GetResponse() proto.Message {
	unresolvedTruncated := d.state.GetUnresolvedBaseDiskIdsTruncated()
	return &protos.RestoreDisksResponse{
		Restored:                       d.state.GetRestored(),
		FailedDiskIds:                  d.state.GetFailedDiskIds(),
		FailedDiskIdsTruncated:         d.state.GetFailedDiskIdsTruncated(),
		UnresolvedBaseDiskIds:          d.state.GetUnresolvedBaseDiskIds(),
		UnresolvedBaseDiskIdsTruncated: unresolvedTruncated,
	}
}

func (d *restoreDisksDescriptor) GetMetadata(
	context.Context,
) (proto.Message, error) {

	return d.GetResponse(), nil
}
