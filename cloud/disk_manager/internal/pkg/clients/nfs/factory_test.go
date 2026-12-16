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
