package nfs

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// The factory does not give a client of a disabled zone. The deleter of such
// a zone succeeds without calls to the zone.
func TestFactoryInDisabledZone(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)

	factory := NewFactory(
		ctx,
		// The disabled zone is already removed from the config of the client.
		&nfs_config.ClientConfig{},
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			Zones: []string{"zone-b"},
		}),
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)

	_, err := factory.NewClient(ctx, "zone-b")
	require.True(t, zones.IsDisabledError(err), "%v", err)

	deleter, err := factory.NewDeleter(ctx, "zone-b")
	require.NoError(t, err)
	require.NoError(t, deleter.Delete(ctx, "filesystem", false /* force */))
	require.NoError(t, deleter.Close())

	// A zone that is unknown and not disabled has neither.
	_, err = factory.NewClient(ctx, "zone-x")
	require.Error(t, err)
	require.False(t, zones.IsZoneError(err))

	_, err = factory.NewDeleter(ctx, "zone-x")
	require.Error(t, err)
	require.False(t, zones.IsZoneError(err))
}
