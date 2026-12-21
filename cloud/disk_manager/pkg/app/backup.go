package app

import (
	"fmt"
	"os"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"
)

////////////////////////////////////////////////////////////////////////////////

type backupS3Config interface {
	GetS3Config() *persistence_config.S3Config
	GetS3Bucket() string
	GetS3KeyPrefix() string
	GetKekFile() string
	GetKekId() string
}

func newBackupS3(
	config backupS3Config,
	creds auth.Credentials,
	clientRegistry metrics.Registry,
	registry metrics.Registry,
	uploadBytesPerSecond uint64,
) (*backup.S3, error) {

	client, err := persistence.NewS3ClientFromConfig(
		config.GetS3Config(),
		clientRegistry,
		nil,
		creds,
	)
	if err != nil {
		return nil, err
	}

	kekFile, kekID := config.GetKekFile(), config.GetKekId()
	var kek []byte
	if kekFile != "" || kekID != "" {
		if kekFile == "" || kekID == "" {
			return nil, fmt.Errorf("set kek file and kek id together")
		}

		kek, err = os.ReadFile(kekFile)
		if err != nil {
			return nil, err
		}
	}

	return backup.NewS3(
		client,
		config.GetS3Bucket(),
		config.GetS3KeyPrefix(),
		kekID,
		kek,
		uploadBytesPerSecond,
		registry,
	)
}
