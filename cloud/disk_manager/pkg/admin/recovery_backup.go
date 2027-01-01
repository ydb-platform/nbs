package admin

import (
	"fmt"
	"os"

	backup_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup/config"

	"github.com/golang/protobuf/proto"
)

// Read connection settings and credential/key file references. The resulting
// description is serialized with every source task, not read from server config.
func readRecoveryBackupConfig(
	filename string,
) (*backup_config.ReadOnlySnapshotStorageBackupConfig, error) {

	if filename == "" {
		return nil, fmt.Errorf("backup source config file is required")
	}

	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	source := &backup_config.ReadOnlySnapshotStorageBackupConfig{}
	if err := proto.UnmarshalText(string(data), source); err != nil {
		return nil, err
	}

	return source, nil
}
