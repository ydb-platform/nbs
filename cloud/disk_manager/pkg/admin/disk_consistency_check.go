package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/gofrs/uuid"
	"github.com/spf13/cobra"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

type diskConsistencyDiskType int

const (
	diskConsistencyDiskTypeCommon diskConsistencyDiskType = iota
	diskConsistencyDiskTypeBase
	diskConsistencyDiskTypeProxyOverlay
)

type diskConsistencyNBSClient interface {
	List(context.Context) ([]string, error)
	DescribeWithoutCopyFallback(context.Context, string) (nbs.DiskParams, error)
}

type diskConsistencyDisk struct {
	DiskID string `json:"disk_id"`
}

type diskConsistencyUncheckedDisk struct {
	DiskID string `json:"disk_id"`
	Error  string `json:"error"`
}

type diskConsistencyCheckResult struct {
	ZoneID string `json:"zone_id"`

	DesyncBaseDisks   []diskConsistencyDisk `json:"desynchronized_base_disks"`
	DesyncCommonDisks []diskConsistencyDisk `json:"desynchronized_common_disks"`

	UncheckedDisks []diskConsistencyUncheckedDisk `json:"unchecked_disks"`
	Warnings       []string                       `json:"warnings"`
	Interrupted    bool                           `json:"interrupted"`
}

////////////////////////////////////////////////////////////////////////////////

func findDiskDesynchronizationCandidates(
	ctx context.Context,
	nbsIDs []string,
	dmIDs []string,
) ([]string, error) {

	if len(nbsIDs) == 0 {
		return nil, ctx.Err()
	}

	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	existingDMIDs := make(map[string]struct{}, len(dmIDs))
	for _, id := range dmIDs {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		existingDMIDs[id] = struct{}{}
	}

	var desynchronizationCandidates []string
	for _, id := range nbsIDs {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		// DM stores the ID without the physical -copy suffix.
		dmID := strings.TrimSuffix(id, "-copy")
		if _, exists := existingDMIDs[dmID]; !exists {
			desynchronizationCandidates = append(
				desynchronizationCandidates,
				id,
			)
		}
	}

	return desynchronizationCandidates, ctx.Err()
}

func classifyDiskForConsistency(
	diskID string,
	baseDiskIDPrefix string,
) diskConsistencyDiskType {

	diskID = strings.TrimSuffix(diskID, "-copy")
	suffix, hasPrefix := strings.CutPrefix(diskID, baseDiskIDPrefix)
	if hasPrefix {
		diskUUID, err := uuid.FromString(suffix)
		matchesGeneratedUUID := err == nil &&
			diskUUID.Version() == uuid.V4 &&
			diskUUID.Variant() == uuid.VariantRFC4122 &&
			diskUUID.String() == suffix
		if matchesGeneratedUUID {
			return diskConsistencyDiskTypeBase
		}
	}

	if strings.HasPrefix(diskID, "proxy-") ||
		strings.HasPrefix(diskID, "proxy_") {

		return diskConsistencyDiskTypeProxyOverlay
	}

	return diskConsistencyDiskTypeCommon
}

func collectDiskIDs(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	baseDiskIDPrefix string,
) (map[diskConsistencyDiskType][]string, error) {

	ids, err := nbsClient.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing NBS volumes: %w", err)
	}

	idsByType := make(map[diskConsistencyDiskType][]string)
	for _, id := range ids {
		err := ctx.Err()
		if err != nil {
			return nil, err
		}

		diskType := classifyDiskForConsistency(id, baseDiskIDPrefix)
		if diskType != diskConsistencyDiskTypeProxyOverlay {
			idsByType[diskType] = append(idsByType[diskType], id)
		}
	}

	return idsByType, ctx.Err()
}

func describeDisksForConsistency(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	ids []string,
	parallelism int,
	consume func(string, error),
) error {

	err := ctx.Err()
	if err != nil {
		return err
	}

	if len(ids) == 0 {
		return nil
	}

	type description struct {
		id  string
		err error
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

				_, err := nbsClient.DescribeWithoutCopyFallback(ctx, id)
				// Drain completed calls even after cancellation to preserve
				// their results.
				results <- description{id: id, err: err}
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
		consume(description.id, description.err)
	}

	return ctx.Err()
}

func confirmDiskDesynchronization(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	baseDiskIDPrefix string,
	parallelism int,
	desynchronizationCandidates []string,
	result *diskConsistencyCheckResult,
) error {

	return describeDisksForConsistency(
		ctx,
		nbsClient,
		desynchronizationCandidates,
		parallelism,
		func(id string, err error) {
			if nbs.IsNotFoundError(err) {
				return
			}

			if err != nil {
				result.UncheckedDisks = append(
					result.UncheckedDisks,
					diskConsistencyUncheckedDisk{
						DiskID: id,
						Error:  fmt.Sprintf("confirming describe: %v", err),
					},
				)

				return
			}

			disk := diskConsistencyDisk{DiskID: id}
			diskType := classifyDiskForConsistency(id, baseDiskIDPrefix)
			if diskType == diskConsistencyDiskTypeBase {
				result.DesyncBaseDisks = append(
					result.DesyncBaseDisks,
					disk,
				)
			} else {
				result.DesyncCommonDisks = append(
					result.DesyncCommonDisks,
					disk,
				)
			}
		},
	)
}

func checkDiskConsistency(
	ctx context.Context,
	nbsClient diskConsistencyNBSClient,
	poolStorage pool_storage.Storage,
	resourceStorage resources.Storage,
	zoneID string,
	baseDiskIDPrefix string,
	describeParallelism int,
) (*diskConsistencyCheckResult, error) {

	if describeParallelism < 1 {
		return nil, fmt.Errorf("describe parallelism must be at least 1")
	}

	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	result := &diskConsistencyCheckResult{
		ZoneID:            zoneID,
		DesyncBaseDisks:   []diskConsistencyDisk{},
		DesyncCommonDisks: []diskConsistencyDisk{},
		UncheckedDisks:    []diskConsistencyUncheckedDisk{},
		Warnings:          []string{},
	}

	idsByType, err := collectDiskIDs(ctx, nbsClient, baseDiskIDPrefix)
	if err != nil {
		return nil, err
	}

	var baseCandidates []string
	if len(idsByType[diskConsistencyDiskTypeBase]) != 0 {
		dmBaseIDs, err := poolStorage.ListExistingBaseDiskIDs(ctx, zoneID)
		if err != nil {
			return nil, fmt.Errorf("reading DM base disks: %w", err)
		}

		baseCandidates, err = findDiskDesynchronizationCandidates(
			ctx,
			idsByType[diskConsistencyDiskTypeBase],
			dmBaseIDs,
		)
		if err != nil {
			return nil, err
		}
	}

	var commonCandidates []string
	if len(idsByType[diskConsistencyDiskTypeCommon]) != 0 {
		dmCommonIDs, err := resourceStorage.ListExistingDiskIDs(ctx, zoneID)
		if err != nil {
			return nil, fmt.Errorf("reading DM common disks: %w", err)
		}

		commonCandidates, err = findDiskDesynchronizationCandidates(
			ctx,
			idsByType[diskConsistencyDiskTypeCommon],
			dmCommonIDs,
		)
		if err != nil {
			return nil, err
		}
	}

	desynchronizationCandidates := append(baseCandidates, commonCandidates...)
	err = confirmDiskDesynchronization(
		ctx,
		nbsClient,
		baseDiskIDPrefix,
		describeParallelism,
		desynchronizationCandidates,
		result,
	)
	if err != nil {
		result.Interrupted = true
		result.Warnings = append(
			result.Warnings,
			"Check interrupted during disk confirmation; "+
				"some disks may not have been checked.",
		)

		return result, fmt.Errorf("disk consistency check interrupted: %w", err)
	}

	if len(result.UncheckedDisks) != 0 {
		return result, fmt.Errorf(
			"disk consistency check is incomplete: "+
				"%d disks could not be checked",
			len(result.UncheckedDisks),
		)
	}

	return result, nil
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

	err := ctx.Err()
	if err != nil {
		return nil, err
	}

	nbsClient, err := nbs.NewClient(
		ctx,
		c.zoneID,
		c.serverConfig.GetNbsConfig(),
	)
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

	resourceStorage, resourceDB, err := newResourceStorage(ctx, c.serverConfig)
	if resourceDB != nil {
		defer resourceDB.Close(ctx)
	}

	if err != nil {
		return nil, err
	}

	return checkDiskConsistency(
		ctx,
		nbsClient,
		poolStorage,
		resourceStorage,
		c.zoneID,
		c.serverConfig.GetPoolsConfig().GetBaseDiskIdPrefix(),
		c.describeParallelism,
	)
}

func (c *diskConsistencyCheck) command(
	run func(context.Context) (*diskConsistencyCheckResult, error),
) *cobra.Command {

	cmd := &cobra.Command{
		Use: "check-consistency",
		Short: "Finds base and ordinary disks present in NBS " +
			"but absent from Disk Manager",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if c.zoneID == "" {
				return fmt.Errorf("--zone-id must not be empty")
			}

			if c.describeParallelism < 1 {
				return fmt.Errorf("--describe-parallelism must be at least 1")
			}

			cmd.SilenceUsage = true
			ctx, stop := signal.NotifyContext(
				cmd.Context(),
				os.Interrupt,
				syscall.SIGTERM,
			)
			defer stop()

			ctx = logging.SetLogger(
				ctx,
				newExportLogger(
					logging.Level(c.clientConfig.GetLoggingConfig().GetLevel()),
				),
			)
			ctx = addAuthHeader(ctx)

			result, checkErr := run(ctx)
			if result != nil {
				encoder := json.NewEncoder(cmd.OutOrStdout())
				encoder.SetIndent("", "  ")

				err := encoder.Encode(result)
				if err != nil {
					return fmt.Errorf(
						"writing disk consistency report: %w",
						err,
					)
				}
			}

			return checkErr
		},
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"Configured zone/cell to check; required",
	)
	cmd.Flags().IntVar(
		&c.describeParallelism,
		"describe-parallelism",
		0,
		"Maximum concurrent describes, at least 1; required",
	)

	for _, name := range []string{"zone-id", "describe-parallelism"} {
		err := cmd.MarkFlagRequired(name)
		if err != nil {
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
