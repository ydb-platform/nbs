package nfs

import (
	"math"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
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

func TestIsZoneSupported(t *testing.T) {
	tests := []struct {
		name   string
		config *nfs_config.ClientConfig
		zoneID string
		want   bool
	}{
		{
			name:   "empty list supports unconfigured zone",
			config: &nfs_config.ClientConfig{},
			zoneID: "zone-a",
			want:   true,
		},
		{
			name: "supported zone without endpoints",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a", "zone-b"},
			},
			zoneID: "zone-b",
			want:   true,
		},
		{
			name: "configured endpoints do not imply support",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
				Zones: map[string]*nfs_config.Zone{
					"zone-b": {Endpoints: []string{"endpoint"}},
				},
			},
			zoneID: "zone-b",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := &factory{config: test.config}
			require.Equal(t, test.want, f.IsZoneSupported(test.zoneID))
		})
	}
}

func TestValidateZoneConfig(t *testing.T) {
	withEndpoints := &nfs_config.Zone{Endpoints: []string{"endpoint"}}
	tests := []struct {
		name     string
		config   *nfs_config.ClientConfig
		disabled []string
		wantErr  string
	}{
		{name: "empty config"},
		{
			name: "supported enabled and disabled zones",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a", "zone-b"},
				Zones: map[string]*nfs_config.Zone{
					"zone-a": withEndpoints,
				},
			},
			disabled: []string{"zone-b"},
		},
		{
			name: "unsupported configured zone",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
				Zones: map[string]*nfs_config.Zone{
					"zone-b": withEndpoints,
				},
			},
			wantErr: `configured zone "zone-b" is not supported`,
		},
		{
			name: "unsupported disabled zone",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
			},
			disabled: []string{"zone-b"},
			wantErr:  `disabled zone "zone-b" is not supported`,
		},
		{
			name: "disabled zone with endpoints",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
				Zones: map[string]*nfs_config.Zone{
					"zone-a": withEndpoints,
				},
			},
			disabled: []string{"zone-a"},
		},
		{
			name: "enabled zone missing from Zones",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
			},
		},
		{
			name: "enabled zone without endpoints",
			config: &nfs_config.ClientConfig{
				SupportedZones: []string{"zone-a"},
				Zones: map[string]*nfs_config.Zone{
					"zone-a": {},
				},
			},
		},
		{
			name: "empty supported list accepts configured and disabled zones",
			config: &nfs_config.ClientConfig{
				Zones: map[string]*nfs_config.Zone{
					"zone-a": withEndpoints,
				},
			},
			disabled: []string{"zone-b"},
		},
		{
			name: "empty supported list accepts disabled configured zone",
			config: &nfs_config.ClientConfig{
				Zones: map[string]*nfs_config.Zone{
					"zone-a": withEndpoints,
				},
			},
			disabled: []string{"zone-a"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateZoneConfig(test.config, test.disabled)
			if len(test.wantErr) != 0 {
				require.EqualError(t, err, test.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}
