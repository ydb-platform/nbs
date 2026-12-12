package tests

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
)

////////////////////////////////////////////////////////////////////////////////

func TestShardManagementRequestTimeoutValidation(t *testing.T) {
	maxTimeout := time.Duration(math.MaxUint32) * time.Millisecond
	tests := []struct {
		name  string
		value string
		valid bool
	}{
		{name: "unset", valid: true},
		{name: "one millisecond", value: "1ms", valid: true},
		{name: "one hour", value: "60m", valid: true},
		{name: "maximum header value", value: maxTimeout.String(), valid: true},
		{name: "invalid syntax", value: "10 min", valid: false},
		{name: "zero", value: "0s", valid: false},
		{name: "negative", value: "-5m", valid: false},
		{name: "less than one millisecond", value: "1ns", valid: false},
		{
			name:  "header overflow",
			value: (maxTimeout + time.Millisecond).String(),
			valid: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := &nfs_config.ClientConfig{
				ShardManagementRequestTimeout: &test.value,
			}

			factory, err := nfs.NewFactory(
				context.Background(),
				config,
				metrics.NewEmptyRegistry(),
				metrics.NewEmptyRegistry(),
				nil,
			)
			if test.valid {
				require.NoError(t, err)
				require.NotNil(t, factory)
			} else {
				require.ErrorContains(t, err, "ShardManagementRequestTimeout")
				require.Nil(t, factory)
			}
		})
	}
}
