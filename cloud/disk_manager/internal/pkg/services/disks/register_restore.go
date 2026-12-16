package disks

import (
	"fmt"
	"time"

	cells_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/cells/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/disks/config"
	pool_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/services/pools/storage"
	"github.com/ydb-platform/nbs/cloud/tasks"
)

func RegisterRestoreForExecution(
	registry *tasks.Registry,
	config *config.DisksConfig,
	disabled *common.DisabledZones,
	factory nbs.Factory,
	resources resources.Storage,
	pools pool_storage.Storage,
	basePrefix, proxyPrefix string,
	requestTimeout string,
	cellsConfig *cells_config.CellsConfig,
) error {

	restoreConfig := config.GetDisksRestoreConfig()
	timeout, err := time.ParseDuration(requestTimeout)
	if err != nil {
		return err
	}

	if timeout <= 0 || restoreConfig.GetConcurrency() == 0 {
		return fmt.Errorf("invalid recovery timeout or concurrency")
	}

	return registry.RegisterForExecution(
		"disks.RestoreDisks",
		func() tasks.Task {
			return &restoreDisksTask{
				storage:        resources,
				poolStorage:    pools,
				restoreConfig:  restoreConfig,
				nbsFactory:     factory,
				disabledZones:  disabled,
				concurrency:    int(restoreConfig.GetConcurrency()),
				requestTimeout: timeout,
				batchSize:      int(restoreConfig.GetBatchSize()),
				basePrefix:     basePrefix,
				proxyPrefix:    proxyPrefix,
				cellsConfig:    cellsConfig,
			}
		},
	)
}
