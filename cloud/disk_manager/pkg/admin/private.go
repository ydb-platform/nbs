package admin

import (
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/spf13/cobra"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	filesystem_snapshot_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/snapshot/protos"
	dataplane_protos "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	"github.com/ydb-platform/nbs/cloud/tasks/headers"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"google.golang.org/protobuf/encoding/protojson"
)

////////////////////////////////////////////////////////////////////////////////

type rebaseOverlayDisk struct {
	config           *client_config.ClientConfig
	zoneID           string
	diskID           string
	targetBaseDiskID string
	async            bool
}

func (c *rebaseOverlayDisk) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &api.RebaseOverlayDiskRequest{
		DiskId: &disk_manager.DiskId{
			ZoneId: c.zoneID,
			DiskId: c.diskID,
		},
		TargetBaseDiskId: c.targetBaseDiskID,
	}

	resp, err := client.RebaseOverlayDisk(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newRebaseOverlayDiskCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &rebaseOverlayDisk{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "rebase-overlay-disk",
		Aliases: []string{"rebase_overlay_disk"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"zone ID where disk is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.diskID, "id", "", "disk ID; required")
	if err := cmd.MarkFlagRequired("id"); err != nil {
		log.Fatalf("Error setting flag id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.targetBaseDiskID,
		"target-base-disk-id",
		"",
		"ID of disk to rebase onto; required",
	)
	if err := cmd.MarkFlagRequired("target-base-disk-id"); err != nil {
		log.Fatalf("Error setting flag target-base-disk-id as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type acquireBaseDisk struct {
	clientConfig      *client_config.ClientConfig
	serverConfig      *server_config.ServerConfig
	srcImageID        string
	overlayDiskZoneID string
	overlayDiskID     string
	async             bool
}

func (c *acquireBaseDisk) run() error {
	ctx := newContext(c.clientConfig)

	resourceStorage, db, err := newResourceStorage(ctx, c.serverConfig)
	if err != nil {
		return fmt.Errorf("failed to create resource storage: %w", err)
	}
	defer db.Close(ctx)

	diskMeta, err := resourceStorage.GetDiskMeta(ctx, c.overlayDiskID)
	if err != nil {
		return fmt.Errorf(
			"failed to get disk meta for %v: %w",
			c.overlayDiskID,
			err,
		)
	}
	if diskMeta == nil {
		return fmt.Errorf(
			"disk %v not found in resource storage",
			c.overlayDiskID,
		)
	}

	overlayDiskKind, ok := stringToDiskKind[diskMeta.Kind]
	if !ok {
		return fmt.Errorf(
			"unknown disk kind %q for disk %v",
			diskMeta.Kind,
			c.overlayDiskID,
		)
	}

	overlayDiskSize := uint64(diskMeta.BlockSize) * diskMeta.BlocksCount

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.clientConfig)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &api.AcquireBaseDiskRequest{
		SrcImageId: c.srcImageID,
		OverlayDiskId: &disk_manager.DiskId{
			ZoneId: c.overlayDiskZoneID,
			DiskId: c.overlayDiskID,
		},
		OverlayDiskKind: disk_manager.DiskKind(overlayDiskKind),
		OverlayDiskSize: overlayDiskSize,
	}

	resp, err := client.AcquireBaseDisk(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newAcquireBaseDiskCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {
	c := &acquireBaseDisk{
		clientConfig: clientConfig,
		serverConfig: serverConfig,
	}

	cmd := &cobra.Command{
		Use: "acquire-base-disk",
		Aliases: []string{
			"acquire_base_disk",
			"acquire-base-disk-slot",
			"acquire_base_disk_slot",
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.srcImageID,
		"src-image-id",
		"",
		"source image ID of base disk; required",
	)
	if err := cmd.MarkFlagRequired("src-image-id"); err != nil {
		log.Fatalf("Error setting flag src-image-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.overlayDiskZoneID,
		"zone-id",
		"",
		"zone ID where overlay disk is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.overlayDiskID,
		"overlay-disk-id",
		"",
		"overlay disk ID; required",
	)
	if err := cmd.MarkFlagRequired("overlay-disk-id"); err != nil {
		log.Fatalf("Error setting flag overlay-disk-id as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type releaseBaseDisk struct {
	config        *client_config.ClientConfig
	zoneID        string
	overlayDiskID string
}

func (c *releaseBaseDisk) run() error {
	ctx := newContext(c.config)

	err := requestConfirmation("overlay disk", c.overlayDiskID)
	if err != nil {
		return err
	}

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &api.ReleaseBaseDiskRequest{
		DiskId: &disk_manager.DiskId{
			ZoneId: c.zoneID,
			DiskId: c.overlayDiskID,
		},
	}

	resp, err := client.ReleaseBaseDisk(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newReleaseBaseDiskCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &releaseBaseDisk{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "release-base-disk",
		Aliases: []string{"release_base_disk"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"overlay disk zone ID where disk is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.overlayDiskID,
		"overlay-disk-id",
		"",
		"overlay disk ID; required",
	)
	if err := cmd.MarkFlagRequired("overlay-disk-id"); err != nil {
		log.Fatalf("Error setting flag overlay-disk-id as required: %v", err)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type retireBaseDisk struct {
	config        *client_config.ClientConfig
	baseDiskID    string
	srcDiskZoneID string
	srcDiskID     string
	async         bool
}

func (c *retireBaseDisk) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &api.RetireBaseDiskRequest{
		BaseDiskId: c.baseDiskID,
		SrcDiskId: &disk_manager.DiskId{
			ZoneId: c.srcDiskZoneID,
			DiskId: c.srcDiskID,
		},
	}

	resp, err := client.RetireBaseDisk(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newRetireBaseDiskCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &retireBaseDisk{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "retire-base-disk",
		Aliases: []string{"retire_base_disk"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.baseDiskID,
		"id",
		"",
		"ID of base disk for retiring; required",
	)
	if err := cmd.MarkFlagRequired("id"); err != nil {
		log.Fatalf("Error setting flag id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.srcDiskZoneID,
		"src-disk-zone-id",
		"",
		"zone ID where source disk is located",
	)
	cmd.Flags().StringVar(&c.srcDiskID, "src-disk-id", "", "id of source disk")

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type retireBaseDisks struct {
	config           *client_config.ClientConfig
	imageID          string
	zoneID           string
	useBaseDiskAsSrc bool
	useImageSize     uint64
	async            bool
}

func (c *retireBaseDisks) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &api.RetireBaseDisksRequest{
		ImageId:          c.imageID,
		ZoneId:           c.zoneID,
		UseBaseDiskAsSrc: c.useBaseDiskAsSrc,
		UseImageSize:     c.useImageSize,
	}

	resp, err := client.RetireBaseDisks(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newRetireBaseDisksCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &retireBaseDisks{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "retire-base-disks",
		Aliases: []string{"retire_base_disks"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.imageID,
		"image-id",
		"",
		"ID of image, base disks created from this image should be retired; required",
	)
	if err := cmd.MarkFlagRequired("image-id"); err != nil {
		log.Fatalf("Error setting flag image-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id", "", "zone ID, where base disks are located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.useBaseDiskAsSrc,
		"use-base-disk-as-src",
		false,
		"enables feature that uses base disk as src when doing retire",
	)

	cmd.Flags().Uint64Var(
		&c.useImageSize,
		"use-image-size",
		0,
		"size of new base disks will be equal to this parameter if it is set",
	)

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type optimizeBaseDisks struct {
	config *client_config.ClientConfig
	async  bool
}

func (c *optimizeBaseDisks) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	resp, err := client.OptimizeBaseDisks(getRequestContext(ctx))
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newOptimizeBaseDisksCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &optimizeBaseDisks{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "optimize-base-disks",
		Aliases: []string{"optimize_base_disks"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type configurePool struct {
	config       *client_config.ClientConfig
	imageID      string
	zoneID       string
	capacity     uint64
	useImageSize bool
}

func (c *configurePool) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	resp, err := client.ConfigurePool(
		getRequestContext(ctx),
		&api.ConfigurePoolRequest{
			ImageId:      c.imageID,
			ZoneId:       c.zoneID,
			Capacity:     int64(c.capacity),
			UseImageSize: c.useImageSize,
		},
	)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newConfigurePoolCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &configurePool{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "configure-pool",
		Aliases: []string{"configure_pool"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.imageID,
		"image-id",
		"",
		"image ID to configure pool for; required",
	)
	if err := cmd.MarkFlagRequired("image-id"); err != nil {
		log.Fatalf("Error setting flag image-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"zone-id ID where pool should be located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().Uint64Var(
		&c.capacity,
		"capacity",
		0,
		"capacity of pool measured in disks; required",
	)
	if err := cmd.MarkFlagRequired("capacity"); err != nil {
		log.Fatalf("Error setting flag capacity as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.useImageSize,
		"use-image-size",
		false,
		"enables feature that allocates base disks according to image size",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type deletePool struct {
	config  *client_config.ClientConfig
	imageID string
	zoneID  string
}

func (c *deletePool) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	resp, err := client.DeletePool(
		getRequestContext(ctx),
		&api.DeletePoolRequest{
			ImageId: c.imageID,
			ZoneId:  c.zoneID,
		},
	)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newDeletePoolCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &deletePool{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "delete-pool",
		Aliases: []string{"delete_pool"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.imageID,
		"image-id",
		"",
		"image ID to delete pool for; required",
	)
	if err := cmd.MarkFlagRequired("image-id"); err != nil {
		log.Fatalf("Error setting flag image-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"zone ID where pool is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type getAliveNodes struct {
	config *client_config.ClientConfig
}

func (l *getAliveNodes) run() error {
	ctx := newContext(l.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, l.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	resp, err := client.GetAliveNodes(ctx)
	if err != nil {
		return err
	}

	for _, node := range resp.GetNodes() {
		nodeJSON, err := protojson.Marshal(node)
		if err != nil {
			return err
		}
		fmt.Println(string(nodeJSON))
	}
	return nil
}

func newGetAliveNodesCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &getAliveNodes{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "get-alive-nodes",
		Aliases: []string{"get_alive_nodes"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type getCheckpointSizeCmd struct {
	clientConfig *client_config.ClientConfig
	serverConfig *server_config.ServerConfig
	diskID       string
	zoneID       string
	checkpointID string
}

func (c *getCheckpointSizeCmd) run() error {
	ctx := newContext(c.clientConfig)
	nbsFactory, err := nbs.NewFactory(
		ctx,
		c.serverConfig.NbsConfig,
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
	if err != nil {
		logging.Error(ctx, "Failed to create nbs factory: %v", err)
		return err
	}

	client, err := nbsFactory.GetClient(ctx, c.zoneID)
	if err != nil {
		return err
	}

	var checkpointSize uint64
	err = client.GetCheckpointSize(
		ctx,
		func(blockIndex uint64, result uint64) error {
			checkpointSize = result
			return nil
		},
		c.diskID,
		c.checkpointID,
		0, // milestoneBlockIndex
		0, // milestoneCheckpointSize
	)
	if err != nil {
		return err
	}

	fmt.Printf("%v\n", checkpointSize)
	return nil
}

func newGetCheckpointSizeCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &getCheckpointSizeCmd{
		clientConfig: clientConfig,
		serverConfig: serverConfig,
	}

	cmd := &cobra.Command{
		Use:     "get-checkpoint-size",
		Aliases: []string{"get_checkpoint_size"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(&c.diskID, "disk-id", "", "disk ID; required")
	if err := cmd.MarkFlagRequired("disk-id"); err != nil {
		log.Fatalf("Error setting flag id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.zoneID, "zone-id", "", "zone ID where disk is located;")
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.checkpointID, "checkpoint-id", "", "checkpoint id")
	if err := cmd.MarkFlagRequired("checkpoint-id"); err != nil {
		log.Fatalf("Error setting flag checkpoint-id as required: %v", err)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type finishExternalFilesystemCreation struct {
	config                     *client_config.ClientConfig
	filesystemID               string
	externalStorageClusterName string
}

func (c *finishExternalFilesystemCreation) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	return client.FinishExternalFilesystemCreation(
		getRequestContext(ctx),
		&api.FinishExternalFilesystemCreationRequest{
			FilesystemId:               c.filesystemID,
			ExternalStorageClusterName: c.externalStorageClusterName,
		},
	)
}

func newFinishExternalFilesystemCreationCmd(
	config *client_config.ClientConfig,
) *cobra.Command {

	c := &finishExternalFilesystemCreation{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "finish-external-filesystem-creation",
		Aliases: []string{"finish_external_filesystem_creation"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.filesystemID,
		"filesystem-id",
		"",
		"filesystem ID to operate on; required",
	)
	if err := cmd.MarkFlagRequired("filesystem-id"); err != nil {
		log.Fatalf("Error setting flag filesystem-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.externalStorageClusterName,
		"external-storage-cluster-name",
		"",
		"external storage cluster name where filesystem's data is located; required",
	)
	if err := cmd.MarkFlagRequired("external-storage-cluster-name"); err != nil {
		log.Fatalf(
			"Error setting flag external-storage-cluster-name as required: %v",
			err,
		)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type finishExternalFilesystemDeletion struct {
	config       *client_config.ClientConfig
	filesystemID string
}

func (c *finishExternalFilesystemDeletion) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewPrivateClientForCLI(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	return client.FinishExternalFilesystemDeletion(
		getRequestContext(ctx),
		&api.FinishExternalFilesystemDeletionRequest{
			FilesystemId: c.filesystemID,
		},
	)
}

func newFinishExternalFilesystemDeletionCmd(
	config *client_config.ClientConfig,
) *cobra.Command {

	c := &finishExternalFilesystemDeletion{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "finish-external-filesystem-deletion",
		Aliases: []string{"finish_external_filesystem_deletion"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.filesystemID,
		"filesystem-id",
		"",
		"filesystem ID to operate on; required",
	)
	if err := cmd.MarkFlagRequired("filesystem-id"); err != nil {
		log.Fatalf("Error setting flag filesystem-id as required: %v", err)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type migrateDiskBetweenCells struct {
	config    *client_config.ClientConfig
	diskID    string
	srcZoneID string
	dstZoneID string
	async     bool
}

func (c *migrateDiskBetweenCells) run() error {
	ctx := newContext(c.config)

	client, err := internal_client.NewClient(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	req := &disk_manager.MigrateDiskRequest{
		DiskId: &disk_manager.DiskId{
			DiskId: c.diskID,
			ZoneId: c.srcZoneID,
		},
		DstZoneId:               c.dstZoneID,
		IsMigrationBetweenCells: true,
	}

	resp, err := client.MigrateDisk(getRequestContext(ctx), req)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %v\n", resp.Id)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, resp.Id)
}

func newMigrateDiskBetweenCellsCmd(config *client_config.ClientConfig) *cobra.Command {
	c := &migrateDiskBetweenCells{
		config: config,
	}

	cmd := &cobra.Command{
		Use:     "migrate-disk-between-cells",
		Aliases: []string{"migrate_disk_between_cells"},
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(&c.diskID, "disk-id", "", "disk ID; required")
	if err := cmd.MarkFlagRequired("disk-id"); err != nil {
		log.Fatalf("Error setting flag disk-id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.srcZoneID, "src-zone-id", "", "source zone ID; required")
	if err := cmd.MarkFlagRequired("src-zone-id"); err != nil {
		log.Fatalf("Error setting flag src-zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.dstZoneID, "dst-zone-id", "", "destination zone ID; required")
	if err := cmd.MarkFlagRequired("dst-zone-id"); err != nil {
		log.Fatalf("Error setting flag dst-zone-id as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type restoreFilesystemShard struct {
	commandWithScheduler
	snapshotID string
	shardID    string
	zoneID     string
	async      bool
}

func (c *restoreFilesystemShard) run() error {
	err := c.init()
	if err != nil {
		return err
	}
	defer c.close()

	client, err := internal_client.NewPrivateClientForCLI(
		c.ctx,
		c.clientConfig,
	)
	if err != nil {
		return err
	}
	defer client.Close()

	taskID, err := c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(
			c.ctx,
			"dataplane.RestoreFilesystemShard_"+c.shardID+"_"+generateID(),
		),
		"dataplane.RestoreFilesystemShard",
		"",
		&filesystem_snapshot_protos.RestoreFilesystemShardRequest{
			Shard: &types.Filesystem{
				ZoneId:       c.zoneID,
				FilesystemId: c.shardID,
			},
			SnapshotId: c.snapshotID,
		},
	)
	if err != nil {
		return err
	}

	fmt.Printf("Task: %v\n", taskID)

	if c.async {
		return nil
	}

	return internal_client.WaitOperation(c.ctx, client, taskID)
}

func newRestoreFilesystemShardCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &restoreFilesystemShard{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig,
			serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use:     "restore-shard",
		Aliases: []string{"restore_shard"},
		Short:   "Restore a filesystem shard from a filesystem snapshot",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.snapshotID,
		"filesystem-snapshot",
		"",
		"ID of filesystem snapshot to restore from; required",
	)
	if err := cmd.MarkFlagRequired("filesystem-snapshot"); err != nil {
		log.Fatalf(
			"Error setting flag filesystem-snapshot as required: %v",
			err,
		)
	}

	cmd.Flags().StringVar(
		&c.shardID,
		"shard-id",
		"",
		"ID of filesystem shard to restore; required",
	)
	if err := cmd.MarkFlagRequired("shard-id"); err != nil {
		log.Fatalf("Error setting flag shard-id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"zone ID where filesystem shard is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"do not wait for task ending",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type scheduleTransferFromBackupToDiskTask struct {
	commandWithScheduler
	zoneID                string
	diskID                string
	srcSnapshotID         string
	srcImageID            string
	expectedFolderID      string
	dstEncryptionDesc     string
	dstEncryptionDescFile string
}

func (c *scheduleTransferFromBackupToDiskTask) newRequest() (
	*dataplane_protos.TransferFromBackupToDiskRequest,
	error,
) {

	srcKind := dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT
	srcID := c.srcSnapshotID
	if len(c.srcImageID) != 0 {
		srcKind = dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE
		srcID = c.srcImageID
	}

	// Required flags may still be passed empty.
	if len(c.zoneID) == 0 || len(c.diskID) == 0 || len(srcID) == 0 {
		return nil, fmt.Errorf("zone-id, id and source id should not be empty")
	}

	request := &dataplane_protos.TransferFromBackupToDiskRequest{
		SrcKind: srcKind,
		SrcId:   srcID,
		DstDisk: &types.Disk{
			ZoneId: c.zoneID,
			DiskId: c.diskID,
		},
		ExpectedFolderId: c.expectedFolderID,
	}

	encryptionDesc := []byte(c.dstEncryptionDesc)
	if len(c.dstEncryptionDescFile) != 0 {
		var err error
		encryptionDesc, err = os.ReadFile(c.dstEncryptionDescFile)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to read dst-encryption-desc-file: %w",
				err,
			)
		}
	}

	if len(encryptionDesc) != 0 {
		request.DstEncryption = &types.EncryptionDesc{}

		// Unknown fields are rejected: a mistyped field should not turn
		// into a desc without mode or key.
		err := protojson.Unmarshal(encryptionDesc, request.DstEncryption)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to parse encryption desc: %w",
				err,
			)
		}
	}

	return request, nil
}

func (c *scheduleTransferFromBackupToDiskTask) run() error {
	request, err := c.newRequest()
	if err != nil {
		return err
	}

	err = c.init()
	if err != nil {
		return err
	}
	defer c.close()

	taskID, err := c.scheduler.ScheduleZonalTask(
		headers.SetIncomingIdempotencyKey(
			c.ctx,
			"dataplane.TransferFromBackupToDisk_"+c.diskID+"_"+generateID(),
		),
		"dataplane.TransferFromBackupToDisk",
		"",
		c.zoneID,
		request,
	)
	if err != nil {
		return err
	}

	fmt.Printf("Task: %v\n", taskID)
	return nil
}

func newScheduleTransferFromBackupToDiskTaskCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &scheduleTransferFromBackupToDiskTask{
		commandWithScheduler: newCommandWithScheduler(
			clientConfig,
			serverConfig,
		),
	}

	cmd := &cobra.Command{
		Use: "schedule-transfer-from-backup-to-disk-task",
		Aliases: []string{
			"schedule_transfer_from_backup_to_disk_task",
		},
		Short: "Fill an existing disk with data of a snapshot or image " +
			"backup",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"zone or cell ID where disk is located; required",
	)
	if err := cmd.MarkFlagRequired("zone-id"); err != nil {
		log.Fatalf("Error setting flag zone-id as required: %v", err)
	}

	cmd.Flags().StringVar(&c.diskID, "id", "", "ID of disk to fill; required")
	if err := cmd.MarkFlagRequired("id"); err != nil {
		log.Fatalf("Error setting flag id as required: %v", err)
	}

	cmd.Flags().StringVar(
		&c.srcSnapshotID,
		"src-snapshot-id",
		"",
		"ID of snapshot to restore from",
	)
	cmd.Flags().StringVar(
		&c.srcImageID,
		"src-image-id",
		"",
		"ID of image to restore from",
	)
	cmd.MarkFlagsOneRequired("src-snapshot-id", "src-image-id")
	cmd.MarkFlagsMutuallyExclusive("src-snapshot-id", "src-image-id")

	cmd.Flags().StringVar(
		&c.expectedFolderID,
		"expected-folder-id",
		"",
		"folder ID the backup should belong to; optional",
	)

	cmd.Flags().StringVar(
		&c.dstEncryptionDesc,
		"dst-encryption-desc",
		"",
		"encryption desc to mount disk with, in JSON format, e.g. "+
			`'{"Mode": "ENCRYPTION_AES_XTS", "KeyHash": "<base64>"}'`+
			"; optional",
	)
	cmd.Flags().StringVar(
		&c.dstEncryptionDescFile,
		"dst-encryption-desc-file",
		"",
		"path to file with encryption desc to mount disk with, in JSON "+
			"format; optional",
	)
	cmd.MarkFlagsMutuallyExclusive(
		"dst-encryption-desc",
		"dst-encryption-desc-file",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

type scheduleRestoreSnapshotDataTaskCmd struct {
	backupSourceFile string
	backupSource     *backup_config.ReadOnlySnapshotStorageBackupConfig
	commandWithScheduler
	recoveryID string
	snapshotID string
	diskID     string
	kind       string
}

func (c *scheduleRestoreSnapshotDataTaskCmd) request() (*dataplane_protos.RestoreSnapshotDataRequest, error) {

	request := &dataplane_protos.RestoreSnapshotDataRequest{
		RecoveryId:   c.recoveryID,
		BackupSource: c.backupSource,
		SnapshotId:   c.snapshotID,
		DiskId:       c.diskID,
	}

	if c.recoveryID == "" {
		return nil, fmt.Errorf("recovery ID is required")
	}

	if c.snapshotID == "" {
		return nil, fmt.Errorf("snapshot id is required")
	}

	switch strings.ToLower(c.kind) {
	case "snapshot":
		request.Kind = dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_SNAPSHOT
		if c.diskID == "" {
			return nil, fmt.Errorf("disk id is required for a snapshot backup")
		}
	case "image":
		request.Kind = dataplane_protos.BackupSourceKind_BACKUP_SOURCE_KIND_IMAGE
	default:
		return nil, fmt.Errorf("backup kind must be snapshot or image")
	}

	return request, nil
}

func (c *scheduleRestoreSnapshotDataTaskCmd) schedule(
	request *dataplane_protos.RestoreSnapshotDataRequest,
) (string, error) {

	return c.scheduler.ScheduleTask(
		headers.SetIncomingIdempotencyKey(
			c.ctx,
			"dataplane.RestoreSnapshotDataTask_"+request.SnapshotId+"_"+generateID(),
		),
		"dataplane.RestoreSnapshotDataTask",
		"",
		request,
	)
}

func (c *scheduleRestoreSnapshotDataTaskCmd) run() error {
	source, err := readRecoveryBackupConfig(c.backupSourceFile)
	if err != nil {
		return err
	}
	c.backupSource = source
	request, err := c.request()
	if err != nil {
		return err
	}

	if err = c.init(); err != nil {
		return err
	}

	defer c.close()

	taskID, err := c.schedule(request)
	if err != nil {
		return err
	}

	fmt.Printf("Task: %v\n", taskID)

	return nil
}

func newScheduleRestoreSnapshotDataTaskCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &scheduleRestoreSnapshotDataTaskCmd{
		commandWithScheduler: newCommandWithScheduler(clientConfig, serverConfig),
	}
	cmd := &cobra.Command{
		Use:     "schedule-restore-snapshot-data-task",
		Aliases: []string{"schedule_restore_snapshot_data_task"},
		Short:   "Restore one snapshot or image from backup S3; requires no concurrent operations on this snapshot",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}
	cmd.Flags().StringVar(
		&c.backupSourceFile, "backup-source-config", "",
		"Read-only backup source protobuf text file; required",
	)
	cmd.Flags().StringVar(
		&c.recoveryID, "recovery-id", "", "Recovery task ID; required",
	)
	cmd.Flags().StringVar(&c.snapshotID, "id", "", "Snapshot or image ID; required")
	cmd.Flags().StringVar(
		&c.diskID,
		"disk-id",
		"",
		"Source disk ID; required for snapshot backups",
	)
	cmd.Flags().StringVar(&c.kind, "kind", "snapshot", "Backup kind: snapshot or image")
	if err := cmd.MarkFlagRequired("id"); err != nil {
		log.Fatalf("Error setting flag id as required: %v", err)
	}

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

func newPrivateCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	cmd := &cobra.Command{
		Use: "private",
	}

	cmd.AddCommand(
		newAcquireBaseDiskCmd(clientConfig, serverConfig),
		newReleaseBaseDiskCmd(clientConfig),
		newRebaseOverlayDiskCmd(clientConfig),
		newRetireBaseDiskCmd(clientConfig),
		newRetireBaseDisksCmd(clientConfig),
		newOptimizeBaseDisksCmd(clientConfig),
		newConfigurePoolCmd(clientConfig),
		newDeletePoolCmd(clientConfig),
		newGetAliveNodesCmd(clientConfig),
		newGetCheckpointSizeCmd(clientConfig, serverConfig),
		newFinishExternalFilesystemCreationCmd(clientConfig),
		newFinishExternalFilesystemDeletionCmd(clientConfig),
		newMigrateDiskBetweenCellsCmd(clientConfig),
		newRestoreFilesystemShardCmd(clientConfig, serverConfig),
		newScheduleTransferFromBackupToDiskTaskCmd(clientConfig, serverConfig),
		newScheduleRestoreSnapshotDataTaskCmd(clientConfig, serverConfig),
		newScheduleRestoreSnapshotsDataplaneDataCmd(clientConfig, serverConfig),
		newRestoreDisksCmd(clientConfig, serverConfig),
		newScheduleSyncBackupS3Cmd(clientConfig, serverConfig),
		newScheduleRestoreBackupChunksToNormalS3Cmd(clientConfig, serverConfig),
	)

	return cmd
}
