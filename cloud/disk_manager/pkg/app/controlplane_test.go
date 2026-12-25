package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

func TestControlplaneRejectsInvalidNFSZoneConfigAtStartup(t *testing.T) {
	config := &server_config.ServerConfig{
		NfsConfig: &nfs_config.ClientConfig{
			SupportedZones: []string{"zone-a"},
			Zones:          map[string]*nfs_config.Zone{"zone-b": {}},
		},
	}

	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.ErrorLevel),
	)
	serve, err := initControlplane(
		ctx,
		config,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	require.Nil(t, serve)
	require.EqualError(t, err, `configured zone "zone-b" is not supported`)
}
