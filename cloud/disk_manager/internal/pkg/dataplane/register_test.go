package dataplane

import (
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/config"
)

////////////////////////////////////////////////////////////////////////////////

func TestValidateDeleteBackupChunksConfig(t *testing.T) {
	err := validateDeleteBackupChunksConfig(&config.DataplaneConfig{})
	require.NoError(t, err)

	err = validateDeleteBackupChunksConfig(
		&config.DataplaneConfig{
			DeleteBackupChunksTaskBatchSize: proto.Uint32(1000),
		},
	)
	require.NoError(t, err)

	for _, invalid := range []*config.DataplaneConfig{
		{DeleteBackupChunksTaskBatchSize: proto.Uint32(0)},
		{DeleteBackupChunksTaskBatchSize: proto.Uint32(1001)},
		{DeleteBackupChunksInflightLimit: proto.Uint32(0)},
		{DeleteBackupChunksTaskBatchesPerRun: proto.Uint32(0)},
	} {
		err = validateDeleteBackupChunksConfig(invalid)
		require.Error(t, err)
	}
}
