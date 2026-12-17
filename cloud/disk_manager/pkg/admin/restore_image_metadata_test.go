package admin

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/images/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	tasks_mocks "github.com/ydb-platform/nbs/cloud/tasks/mocks"
)

////////////////////////////////////////////////////////////////////////////////

func TestRestoreImageMetadataSchedulesTask(t *testing.T) {
	for _, expectedError := range []error{
		nil,
		errors.NewRetriableErrorf("YDB unavailable"),
	} {
		scheduler := tasks_mocks.NewSchedulerMock()
		scheduler.On(
			"ScheduleTask",
			mock.Anything,
			"images.RestoreImageMetadata",
			"",
			&protos.RestoreImageMetadataRequest{},
		).Return("restore-task", expectedError).Once()
		c := &restoreImageMetadata{
			commandWithScheduler: commandWithScheduler{
				ctx:       context.Background(),
				scheduler: scheduler,
			},
		}

		taskID, err := c.schedule()
		require.Equal(t, "restore-task", taskID)
		require.Equal(t, expectedError, err)
		scheduler.AssertExpectations(t)
	}
}

func TestRestoreImageMetadataCommandFlags(t *testing.T) {
	cmd := newRestoreImageMetadataCmd(
		&client_config.ClientConfig{},
		&server_config.ServerConfig{},
	)
	require.Equal(t, "restore-metadata", cmd.Name())
	require.Nil(t, cmd.Flags().Lookup("id"))
	require.Nil(t, cmd.Flags().Lookup("disk-id"))
	require.NoError(t, cmd.ValidateRequiredFlags())
	parent := newImagesCmd(
		&client_config.ClientConfig{},
		&server_config.ServerConfig{},
	)
	found, _, err := parent.Find([]string{"restore-metadata"})
	require.NoError(t, err)
	require.Equal(t, "restore-metadata", found.Name())
}

func TestRestoreImageMetadataValidation(t *testing.T) {
	c := &restoreImageMetadata{
		commandWithScheduler: newCommandWithScheduler(
			&client_config.ClientConfig{},
			&server_config.ServerConfig{},
		),
	}

	require.ErrorContains(t, c.validate(), "backup is not configured")
	c.serverConfig.SnapshotStorageBackupConfig =
		&backup_config.SnapshotStorageBackupConfig{}
	require.Error(t, c.validate())
	c.serverConfig.ReadOnlySnapshotStorageBackupConfigs =
		[]*backup_config.ReadOnlySnapshotStorageBackupConfig{{}}
	require.NoError(t, c.validate())
}

func TestRestoreImageMetadataReadOnlyBackupConfiguration(t *testing.T) {
	backups := []*backup_config.ReadOnlySnapshotStorageBackupConfig{{}}
	c := &restoreImageMetadata{
		commandWithScheduler: newCommandWithScheduler(
			&client_config.ClientConfig{},
			&server_config.ServerConfig{
				ReadOnlySnapshotStorageBackupConfigs: backups,
			},
		),
	}

	require.NoError(t, c.validate())
}
