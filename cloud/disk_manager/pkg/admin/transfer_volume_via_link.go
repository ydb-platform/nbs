package admin

import (
	"fmt"
	"log"

	"github.com/spf13/cobra"
	disk_manager "github.com/ydb-platform/nbs/cloud/disk_manager/api"
	internal_client "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/client"
	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
)

////////////////////////////////////////////////////////////////////////////////

type transferVolumeViaLink struct {
	config       *client_config.ClientConfig
	srcDiskID    string
	targetCellID string
	zoneID       string
	async        bool
}

func (c *transferVolumeViaLink) run() error {
	if c.srcDiskID == "" {
		return fmt.Errorf("source disk ID is required")
	}

	ctx := newContext(c.config)
	client, err := internal_client.NewClient(ctx, c.config)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	defer client.Close()

	operation, err := client.TransferVolumeViaLink(
		getRequestContext(ctx),
		&disk_manager.TransferVolumeViaLinkRequest{
			SrcDiskId: c.srcDiskID,
			DstCellId: c.targetCellID,
			ZoneId:    c.zoneID,
		},
	)
	if err != nil {
		return err
	}

	fmt.Printf("Operation: %s\n", operation.Id)
	if c.async {
		return nil
	}

	return internal_client.WaitOperation(ctx, client, operation.Id)
}

////////////////////////////////////////////////////////////////////////////////

func newTransferVolumeViaLinkCmd(
	config *client_config.ClientConfig,
) *cobra.Command {

	c := &transferVolumeViaLink{config: config}
	cmd := &cobra.Command{
		Use:  "transfer-volume-via-link",
		Args: cobra.NoArgs,
		Short: "Transfer a managed disk via an NBS link. " +
			"NBS deletes the source after handover",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.srcDiskID,
		"src-disk-id",
		"",
		"Logical source disk ID (required)",
	)
	cmd.Flags().StringVar(
		&c.targetCellID,
		"dst-cell-id",
		"",
		"Destination cell ID (default: the current cell of the source disk)",
	)
	cmd.Flags().StringVar(
		&c.zoneID,
		"zone-id",
		"",
		"Optional public zone to verify for both cells",
	)
	cmd.Flags().BoolVar(
		&c.async,
		"async",
		false,
		"Return without waiting for completion",
	)

	if err := cmd.MarkFlagRequired("src-disk-id"); err != nil {
		log.Fatalf("Error setting flag src-disk-id as required: %v", err)
	}

	return cmd
}
