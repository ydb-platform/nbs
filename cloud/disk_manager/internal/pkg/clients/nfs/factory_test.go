package nfs

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
)

func TestParseFilestoreControlRequestsTimeout(t *testing.T) {
	maxTimeout := time.Duration(math.MaxInt64)
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{
			name:  "unset",
			value: (&nfs_config.ClientConfig{}).GetFilestoreControlRequestsTimeout(),
		},
		{name: "empty"},
		{name: "zero", value: "0s"},
		{name: "one nanosecond", value: "1ns", want: time.Nanosecond},
		{name: "one hour", value: "60m", want: time.Hour},
		{name: "maximum duration", value: maxTimeout.String(), want: maxTimeout},
		{name: "invalid syntax", value: "10 min", wantErr: true},
		{name: "negative", value: "-5m", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			timeout, err := parseFilestoreControlRequestsTimeout(test.value)
			if test.wantErr {
				require.ErrorContains(t, err, "FilestoreControlRequestsTimeout")
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, timeout)
		})
	}
}
