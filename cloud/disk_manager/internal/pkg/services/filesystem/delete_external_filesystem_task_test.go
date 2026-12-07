package filesystem

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/filesystem/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

// Nobody deletes an external filesystem of a disabled zone manually, so the
// task does not wait for that.
func TestDeleteExternalFilesystemTaskZones(t *testing.T) {
	testCases := []struct {
		name         string
		disabledZone string
		waits        bool
	}{
		{name: "zone is disabled", disabledZone: "zone"},
		{name: "another zone is disabled", disabledZone: "other-zone", waits: true},
		{name: "no disabled zones", waits: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.DebugLevel),
			)

			var disabledZones []string
			if len(testCase.disabledZone) != 0 {
				disabledZones = []string{testCase.disabledZone}
			}

			task := &deleteExternalFilesystemTask{
				zonePolicy: zones.NewPolicy(&server_config.DisabledZonesConfig{
					Zones: disabledZones,
				}),
				request: &protos.DeleteFilesystemRequest{
					Filesystem: &protos.FilesystemId{
						ZoneId:       "zone",
						FilesystemId: "filesystem",
					},
				},
				state: &protos.DeleteFilesystemTaskState{},
			}

			err := task.Run(ctx, newExecutionContextMock())
			if testCase.waits {
				require.True(
					t,
					errors.Is(err, errors.NewInterruptExecutionError()),
					"%v",
					err,
				)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
