package admin

import (
	"testing"

	"github.com/stretchr/testify/require"

	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
)

////////////////////////////////////////////////////////////////////////////////

func TestScheduleTransferFromBackupToDiskTaskWithoutBackupConfig(t *testing.T) {
	cmd := newScheduleTransferFromBackupToDiskTaskCmd(
		nil, // clientConfig
		&server_config.ServerConfig{},
	)
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	cmd.SetArgs([]string{"--zone-id=zone", "--id=disk", "--src-image-id=image"})
	require.ErrorContains(t, cmd.Execute(), "backup is not configured")
}
