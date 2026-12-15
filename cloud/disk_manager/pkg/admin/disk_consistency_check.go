package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

const diskConsistencyDMReadBatchSize = 1000

type diskConsistencyNBSClient interface {
	List(context.Context) ([]string, error)
	DescribeExact(context.Context, string) (nbs.DiskParams, error)
}

type diskConsistencyBaseDisk struct {
	DiskID         string   `json:"disk_id"`
	ExistsIn       string   `json:"exists_in"`
	DMStatus       string   `json:"dm_status"`
	OverlayDiskIDs []string `json:"overlay_disk_ids"`
}

type diskConsistencyUncheckedDisk struct {
	DiskID string `json:"disk_id"`
	Error  string `json:"error"`
}

type diskConsistencyCheckResult struct {
	ZoneID                  string                         `json:"zone_id"`
	DesynchronizedBaseDisks []diskConsistencyBaseDisk      `json:"desynchronized_base_disks"`
	UncheckedDisks          []diskConsistencyUncheckedDisk `json:"unchecked_disks"`
	Warnings                []string                       `json:"warnings"`
	Interrupted             bool                           `json:"interrupted"`
}

type diskConsistencyNBSInventory struct {
	volumesByID                map[string]nbs.DiskParams
	unknownIDs                 map[string]bool
	overlayDiskIDsByBaseDiskID map[string][]string
}

////////////////////////////////////////////////////////////////////////////////

func checkDiskConsistency(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	poolStorage pool_storage.Storage,
	zoneID string,
	describeParallelism int,
) (*diskConsistencyCheckResult, error) {

	if describeParallelism < 1 {
		return nil, fmt.Errorf("describe parallelism must be at least 1")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	result := &diskConsistencyCheckResult{
		ZoneID:                  zoneID,
		DesynchronizedBaseDisks: []diskConsistencyBaseDisk{},
		UncheckedDisks:          []diskConsistencyUncheckedDisk{},
		Warnings:                []string{},
	}

	inventory, err := collectNBSInventory(ctx, nbsClient, describeParallelism, result)
	if err != nil {
		return nil, err
	}

	disks, err := poolStorage.ListAllBaseDiskStatesInZone(ctx, zoneID)
	if err != nil {
		return nil, fmt.Errorf("reading DM base disks: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("reading DM base disks: %w", err)
	}

	dmDisks := make(map[string]pool_storage.BaseDiskState, len(disks))
	for _, disk := range disks {
		if ctx.Err() != nil {
			break
		}
		dmDisks[disk.ID] = disk
	}

	desynchronizationCandidates := findBaseDiskDesynchronizationCandidates(
		ctx, inventory, dmDisks,
	)
	stage := "base disk comparison"
	err = ctx.Err()
	if err == nil {
		stage = "base disk confirmation"
		err = confirmBaseDiskDesynchronization(
			ctx, nbsClient, poolStorage, describeParallelism, dmDisks, inventory.overlayDiskIDsByBaseDiskID,
			desynchronizationCandidates, result,
		)
	}

	if err != nil {
		result.Interrupted = true
		result.Warnings = append(result.Warnings,
			fmt.Sprintf("Check interrupted during %s; some base disks may not have been checked.", stage),
		)
		return result, fmt.Errorf("disk consistency check interrupted: %w", err)
	}

	if len(result.UncheckedDisks) != 0 {
		return result, fmt.Errorf("disk consistency check is incomplete: %d disks could not be checked", len(result.UncheckedDisks))
	}
	return result, nil
}

func collectNBSInventory(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	parallelism int,
	result *diskConsistencyCheckResult,
) (diskConsistencyNBSInventory, error) {

	inventory := diskConsistencyNBSInventory{
		volumesByID:                make(map[string]nbs.DiskParams),
		unknownIDs:                 make(map[string]bool),
		overlayDiskIDsByBaseDiskID: make(map[string][]string),
	}

	ids, err := nbsClient.List(ctx)
	if err != nil {
		return inventory, fmt.Errorf("listing NBS volumes: %w", err)
	}

	err = describeDisksForConsistency(ctx, nbsClient, ids, parallelism,
		func(id string, params nbs.DiskParams, err error) {
			if err != nil {
				// NotFound IDs never enter the working inventory.
				if nbs.IsNotFoundError(err) {
					return
				}
				inventory.unknownIDs[id] = true
				result.UncheckedDisks = append(result.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: id, Error: fmt.Sprintf("initial describe: %v", err),
				})
				return
			}

			inventory.volumesByID[id] = params
			if params.BaseDiskID != "" {
				inventory.overlayDiskIDsByBaseDiskID[params.BaseDiskID] = append(
					inventory.overlayDiskIDsByBaseDiskID[params.BaseDiskID], id,
				)
			}
		},
	)

	if err != nil {
		return inventory, fmt.Errorf("describing NBS volumes: %w", err)
	}
	if len(inventory.unknownIDs) != 0 {
		result.Warnings = append(result.Warnings,
			"Overlay references may be incomplete: some volumes could not be described.",
		)
	}

	return inventory, nil
}

func findBaseDiskDesynchronizationCandidates(
	ctx context.Context,
	inventory diskConsistencyNBSInventory,
	dmDisks map[string]pool_storage.BaseDiskState,
) map[string]string {

	desynchronizationCandidates := make(map[string]string)
	for id, volume := range inventory.volumesByID {
		if ctx.Err() != nil {
			break
		}
		if !volume.IsSystem || volume.BaseDiskID != "" {
			continue
		}
		if disk, ok := dmDisks[id]; !ok || disk.Status == "deleted" {
			desynchronizationCandidates[id] = "nbs"
		}
	}

	for id, disk := range dmDisks {
		if ctx.Err() != nil {
			break
		}
		if disk.Status != "ready" || inventory.unknownIDs[id] {
			continue
		}
		if _, ok := inventory.volumesByID[id]; !ok {
			desynchronizationCandidates[id] = "dm"
		}
	}
	return desynchronizationCandidates
}

func confirmBaseDiskDesynchronization(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	poolStorage pool_storage.Storage,
	parallelism int,
	dmDisks map[string]pool_storage.BaseDiskState,
	overlayDiskIDsByBaseDiskID map[string][]string,
	desynchronizationCandidates map[string]string,
	result *diskConsistencyCheckResult,
) error {

	desynchronizationCandidateIDs := make([]string, 0, len(desynchronizationCandidates))
	for id := range desynchronizationCandidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		desynchronizationCandidateIDs = append(desynchronizationCandidateIDs, id)
	}

	var dmCandidateIDs []string
	err := describeDisksForConsistency(ctx, nbsClient, desynchronizationCandidateIDs, parallelism,
		func(id string, params nbs.DiskParams, err error) {
			existsIn := desynchronizationCandidates[id]

			if err != nil && !nbs.IsNotFoundError(err) {
				operation := "confirming describe NBS -> DM"
				if existsIn == "dm" {
					operation = "confirming describe DM -> NBS"
				}

				result.UncheckedDisks = append(result.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: id, Error: fmt.Sprintf("%s: %v", operation, err),
				})
				return
			}

			diskDisappearedFromNBS := existsIn == "nbs" && nbs.IsNotFoundError(err)
			diskAppearedInNBS := existsIn == "dm" && err == nil
			if diskDisappearedFromNBS || diskAppearedInNBS {
				return
			}

			if existsIn == "dm" {
				dmCandidateIDs = append(dmCandidateIDs, id)
				return
			}

			links := overlayDiskIDsByBaseDiskID[id]
			if links == nil {
				links = []string{}
			}

			result.DesynchronizedBaseDisks = append(result.DesynchronizedBaseDisks, diskConsistencyBaseDisk{
				DiskID: id, ExistsIn: existsIn, DMStatus: dmDisks[id].Status,
				OverlayDiskIDs: links,
			})
		},
	)
	if err != nil {
		return err
	}

	return confirmDMBaseDiskDesynchronization(
		ctx, poolStorage, dmCandidateIDs, overlayDiskIDsByBaseDiskID, result,
	)
}

func confirmDMBaseDiskDesynchronization(
	ctx context.Context,
	poolStorage pool_storage.Storage,
	ids []string,
	overlayDiskIDsByBaseDiskID map[string][]string,
	result *diskConsistencyCheckResult,
) error {

	for start := 0; start < len(ids); start += diskConsistencyDMReadBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}

		batchIDs := ids[start:min(start+diskConsistencyDMReadBatchSize, len(ids))]
		disks, err := poolStorage.GetBaseDiskStates(ctx, batchIDs)
		if err != nil {
			reason := fmt.Sprintf("confirming DM state DM -> NBS: %v", err)
			for _, id := range batchIDs {
				result.UncheckedDisks = append(result.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: id, Error: reason,
				})
			}

			continue
		}

		for _, disk := range disks {
			switch disk.Status {
			case "ready":
				links := overlayDiskIDsByBaseDiskID[disk.ID]
				if links == nil {
					links = []string{}
				}

				result.DesynchronizedBaseDisks = append(result.DesynchronizedBaseDisks, diskConsistencyBaseDisk{
					DiskID: disk.ID, ExistsIn: "dm", DMStatus: disk.Status, OverlayDiskIDs: links,
				})
			case "scheduling", "creating", "deleting", "deleted", "creation_failed":
				continue
			default:
				result.UncheckedDisks = append(result.UncheckedDisks, diskConsistencyUncheckedDisk{
					DiskID: disk.ID, Error: fmt.Sprintf("confirming DM state DM -> NBS: unknown status %q", disk.Status),
				})
			}
		}
	}

	return ctx.Err()
}

////////////////////////////////////////////////////////////////////////////////

func describeDisksForConsistency(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	ids []string,
	parallelism int,
	consume func(string, nbs.DiskParams, error),
) error {

	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	type description struct {
		id     string
		params nbs.DiskParams
		err    error
	}

	jobs := make(chan string)
	results := make(chan description)
	workerCount := min(parallelism, len(ids))
	var wg sync.WaitGroup
	wg.Add(workerCount + 1)

	for i := 0; i < workerCount; i++ {
		go func() {
			defer wg.Done()
			for id := range jobs {
				if ctx.Err() != nil {
					return
				}
				params, err := nbsClient.DescribeExact(ctx, id)
				// Drain completed calls even after cancellation to preserve their results.
				results <- description{id: id, params: params, err: err}
			}
		}()
	}

	go func() {
		defer wg.Done()
		defer close(jobs)

		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}

			select {
			case jobs <- id:
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	for description := range results {
		consume(description.id, description.params, description.err)
	}

	return ctx.Err()
}

////////////////////////////////////////////////////////////////////////////////

type diskConsistencyCheck struct {
	clientConfig        *client_config.ClientConfig
	serverConfig        *server_config.ServerConfig
	zoneID              string
	describeParallelism int
}

func (c *diskConsistencyCheck) run(
	ctx context.Context,
) (*diskConsistencyCheckResult, error) {

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	nbsClient, err := nbs.NewTestingClient(ctx, c.zoneID, c.serverConfig.GetNbsConfig())
	if err != nil {
		return nil, fmt.Errorf("failed to create NBS client: %w", err)
	}
	defer nbsClient.Close()

	poolStorage, db, err := newPoolStorage(ctx, c.serverConfig)
	if db != nil {
		defer db.Close(ctx)
	}
	if err != nil {
		return nil, err
	}

	return checkDiskConsistency(ctx, nbsClient, poolStorage, c.zoneID, c.describeParallelism)
}

func (c *diskConsistencyCheck) command(
	run func(context.Context) (*diskConsistencyCheckResult, error),
) *cobra.Command {

	cmd := &cobra.Command{
		Use:   "check-consistency",
		Short: "Checks base disk consistency between NBS and Disk Manager",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if c.zoneID == "" {
				return fmt.Errorf("--zone-id must not be empty")
			}

			if c.describeParallelism < 1 {
				return fmt.Errorf("--describe-parallelism must be at least 1")
			}

			cmd.SilenceUsage = true
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			ctx = logging.SetLogger(ctx, newExportLogger(logging.Level(c.clientConfig.GetLoggingConfig().GetLevel())))
			ctx = addAuthHeader(ctx)

			result, checkErr := run(ctx)
			if result != nil {
				encoder := json.NewEncoder(cmd.OutOrStdout())
				encoder.SetIndent("", "  ")
				if err := encoder.Encode(result); err != nil {
					return fmt.Errorf("writing disk consistency report: %w", err)
				}
			}
			return checkErr
		},
	}

	cmd.Flags().StringVar(&c.zoneID, "zone-id", "", "Configured zone/cell to check; required")
	cmd.Flags().IntVar(&c.describeParallelism, "describe-parallelism", 0, "Maximum concurrent describes, at least 1; required")

	for _, name := range []string{"zone-id", "describe-parallelism"} {
		if err := cmd.MarkFlagRequired(name); err != nil {
			log.Fatalf("Error setting flag %s as required: %v", name, err)
		}
	}
	return cmd
}

func newDiskConsistencyCheckCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &diskConsistencyCheck{
		clientConfig: clientConfig,
		serverConfig: serverConfig,
	}
	return c.command(c.run)
}
