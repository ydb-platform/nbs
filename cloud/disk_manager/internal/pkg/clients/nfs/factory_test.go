package nfs

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

func TestParseNonNegativeTimeout(t *testing.T) {
	maxTimeout := time.Duration(math.MaxInt64)
	config := &nfs_config.ClientConfig{}
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{
			name:  "unset",
			value: config.GetFilestoreControlRequestsTimeout(),
		},
		{name: "empty", wantErr: true},
		{name: "zero", value: "0s"},
		{name: "one nanosecond", value: "1ns", want: time.Nanosecond},
		{name: "one hour", value: "60m", want: time.Hour},
		{
			name:  "maximum duration",
			value: maxTimeout.String(),
			want:  maxTimeout,
		},
		{name: "invalid syntax", value: "10 min", wantErr: true},
		{name: "negative", value: "-5m", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			timeout, err := parseNonNegativeTimeout(
				"FilestoreControlRequestsTimeout",
				test.value,
			)
			if test.wantErr {
				require.ErrorContains(t, err, "FilestoreControlRequestsTimeout")
				return
			}

			require.NoError(t, err)
			require.Equal(t, test.want, timeout)
		})
	}
}

func TestValidateClientTimeouts(t *testing.T) {
	tests := []struct {
		name    string
		config  *nfs_config.ClientConfig
		wantErr string
	}{
		{name: "defaults", config: &nfs_config.ClientConfig{}},
		{
			name: "zero",
			config: &nfs_config.ClientConfig{
				DurableClientTimeout:            proto.String("0s"),
				GrpcClientTimeout:               proto.String("0s"),
				FilestoreControlRequestsTimeout: proto.String("0s"),
			},
		},
		{
			name: "empty filestore control timeout",
			config: &nfs_config.ClientConfig{
				FilestoreControlRequestsTimeout: proto.String(""),
			},
			wantErr: "FilestoreControlRequestsTimeout",
		},
		{
			name: "negative durable timeout",
			config: &nfs_config.ClientConfig{
				DurableClientTimeout: proto.String("-1s"),
			},
			wantErr: "DurableClientTimeout",
		},
		{
			name: "negative grpc timeout",
			config: &nfs_config.ClientConfig{
				GrpcClientTimeout: proto.String("-1s"),
			},
			wantErr: "GrpcClientTimeout",
		},
		{
			name: "negative filestore control timeout",
			config: &nfs_config.ClientConfig{
				FilestoreControlRequestsTimeout: proto.String("-1s"),
			},
			wantErr: "FilestoreControlRequestsTimeout",
		},
		{
			name: "invalid durable timeout",
			config: &nfs_config.ClientConfig{
				DurableClientTimeout: proto.String("invalid"),
			},
			wantErr: "DurableClientTimeout",
		},
		{
			name: "invalid grpc timeout",
			config: &nfs_config.ClientConfig{
				GrpcClientTimeout: proto.String("invalid"),
			},
			wantErr: "GrpcClientTimeout",
		},
		{
			name: "invalid filestore control timeout",
			config: &nfs_config.ClientConfig{
				FilestoreControlRequestsTimeout: proto.String("invalid"),
			},
			wantErr: "FilestoreControlRequestsTimeout",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateClientTimeouts(test.config)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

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
		nil, // deletionQueue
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

////////////////////////////////////////////////////////////////////////////////

type testDeletionQueue struct {
	zones.DeletionQueue
	entries []zones.DeletionEntry
}

func (q *testDeletionQueue) Put(
	ctx context.Context,
	entry zones.DeletionEntry,
) error {

	q.entries = append(q.entries, entry)
	return nil
}

// The factory does not give a client of a temporarily unavailable zone. The
// deleter of such a zone saves the deletion to the deletion queue and succeeds
// without calls to the zone.
func TestFactoryInUnavailableZone(t *testing.T) {
	ctx := logging.SetLogger(
		context.Background(),
		logging.NewStderrLogger(logging.DebugLevel),
	)
	queue := &testDeletionQueue{}

	factory := NewFactory(
		ctx,
		&nfs_config.ClientConfig{},
		zones.NewPolicy(&server_config.DisabledZonesConfig{
			UnavailableZones: []string{"zone-u"},
		}),
		queue,
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)

	_, err := factory.NewClient(ctx, "zone-u")
	require.True(t, zones.IsUnavailableError(err), "%v", err)

	deleter, err := factory.NewDeleter(ctx, "zone-u")
	require.NoError(t, err)
	require.NoError(t, deleter.Delete(ctx, "filesystem", false /* force */))
	require.NoError(t, deleter.Close())

	require.Equal(t, []zones.DeletionEntry{
		{ZoneID: "zone-u", Kind: zones.DeletionKindFilesystem, ID: "filesystem"},
	}, queue.entries)
}
