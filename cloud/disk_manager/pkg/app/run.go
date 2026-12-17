package app

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/accounting"
	internal_auth "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/scrubbing"
	filesystem_snapshot "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/filesystem/snapshot"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/health"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/performance"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/util"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/auth"
	"github.com/ydb-platform/nbs/cloud/disk_manager/pkg/snapshot"
	"github.com/ydb-platform/nbs/cloud/tasks"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
	tasks_storage "github.com/ydb-platform/nbs/cloud/tasks/storage"
	"github.com/ydb-platform/nbs/cloud/tasks/tracing"
)

////////////////////////////////////////////////////////////////////////////////

func Run(
	appName string,
	defaultConfigFilePath string,
	newMetricsRegistry metrics.NewRegistryFunc,
	newAuthorizer auth.NewAuthorizer,
	newSnapshotStorageQuotaReporter snapshot.NewSnapshotStorageQuotaReporterFunc,
) {

	var configFilePath string
	config := &server_config.ServerConfig{}

	var rootCmd = &cobra.Command{
		Use:   appName,
		Short: "Disk Manager Server",
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return util.ParseProto(configFilePath, config)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return run(
				config,
				newMetricsRegistry,
				newAuthorizer,
				newSnapshotStorageQuotaReporter,
			)
		},
	}
	rootCmd.Flags().StringVar(
		&configFilePath,
		"config",
		defaultConfigFilePath,
		"Path to the config file",
	)

	if err := rootCmd.Execute(); err != nil {
		log.Fatalf("Error: %v", err)
	}
}

////////////////////////////////////////////////////////////////////////////////

func run(
	config *server_config.ServerConfig,
	newMetricsRegistry metrics.NewRegistryFunc,
	newAuthorizer auth.NewAuthorizer,
	newSnapshotStorageQuotaReporter snapshot.NewSnapshotStorageQuotaReporterFunc,
) error {

	ignoreSigpipe()

	// Use cancellable context.
	ctx := context.Background()

	var hostname string

	// TODO: move hostname from GrpcConfig.
	if config.GrpcConfig != nil {
		hostname = config.GetGrpcConfig().GetHostname()
	}

	logger := logging.NewLogger(config.LoggingConfig)
	ctx = logging.SetLogger(ctx, logger)

	disabledZones := common.NewDisabledZones(config.GetDisabledZonesConfig().GetZones())

	logging.Info(ctx, "Locking process memory")

	if config.GetLockProcessMemory() {
		err := util.LockProcessMemory()
		if err != nil {
			logging.Error(ctx, "Failed to lock process memory: %v", err)
			return err
		}
	}

	var err error

	if len(hostname) == 0 {
		hostname, err = os.Hostname()
		if err != nil {
			logging.Error(ctx, "Failed to get hostname from OS: %v", err)
			return err
		}
	}

	logging.Info(ctx, "Starting monitoring")
	mon := monitoring.NewMonitoring(config.MonitoringConfig, newMetricsRegistry)
	mon.Start(ctx)

	var disableAuthorization float64
	if config.GetAuthConfig().GetDisableAuthorization() {
		disableAuthorization = 1
	}
	mon.NewRegistry("auth").Gauge("disableAuthorization").Set(disableAuthorization)

	accounting.Init(mon.NewRegistry("accounting"))

	if config.TracingConfig != nil {
		logging.Info(ctx, "Initializing tracing")
		shutdown, err := tracing.InitTracing(ctx, config.TracingConfig)
		if err != nil {
			logging.Error(ctx, "Failed to initialize tracing: %v", err)
			return err
		}
		defer shutdown(ctx)
	}

	creds, err := internal_auth.NewCredentials(ctx, config.GetAuthConfig())
	if err != nil {
		logging.Error(ctx, "Failed to create credentials: %v", err)
		return err
	}

	logging.Info(ctx, "Initializing YDB client")
	ydbClientRegistry := mon.NewRegistry("ydb_client")
	db, err := persistence.NewYDBClient(
		ctx,
		config.PersistenceConfig,
		ydbClientRegistry,
		persistence.WithRegistry(mon.NewRegistry("ydb")),
		persistence.WithCredentials(creds),
	)
	if err != nil {
		logging.Error(ctx, "Failed to initialize YDB client: %v", err)
		return err
	}
	defer db.Close(ctx)
	logging.Info(ctx, "Initialized YDB client")

	taskMetricsRegistry := mon.NewRegistry("tasks")
	taskStorage, err := tasks_storage.NewStorage(
		config.TasksConfig,
		taskMetricsRegistry,
		db,
	)
	if err != nil {
		logging.Error(ctx, "Failed to initialize task storage: %v", err)
		return err
	}

	logging.Info(ctx, "Creating task scheduler")
	taskRegistry := tasks.NewRegistry()
	taskScheduler, err := tasks.NewScheduler(
		ctx,
		taskRegistry,
		taskStorage,
		config.TasksConfig,
		taskMetricsRegistry,
	)
	if err != nil {
		logging.Error(ctx, "Failed to create task scheduler: %v", err)
		return err
	}

	nbsClientMetricsRegistry := mon.NewRegistry("nbs_client")
	nbsSessionMetricsRegistry := mon.NewRegistry("nbs_session")
	nbsConfig := config.GetNbsConfig()
	nbsRefreshCertsPeriod, err := time.ParseDuration(
		nbsConfig.GetRefreshCertsPeriod(),
	)
	if err != nil {
		logging.Error(
			ctx,
			"Failed to parse NBS client RefreshCertsPeriod: %v",
			err,
		)
		return err
	}

	nbsTlsProvider, err := common.NewGrpcClientTlsProvider(
		ctx,
		nbsConfig.GetInsecure(),
		common.GrpcClientTlsProviderConfig{
			RootCertsFile: nbsConfig.GetRootCertsFile(),
			RefreshPeriod: nbsRefreshCertsPeriod,
		},
		nbsClientMetricsRegistry,
	)
	if err != nil {
		return err
	}

	nbsFactory, err := nbs.NewFactoryWithCreds(
		ctx,
		nbsConfig,
		creds,
		nbsClientMetricsRegistry,
		nbsSessionMetricsRegistry,
		nbsTlsProvider,
	)
	if err != nil {
		logging.Error(ctx, "Failed to create nbs factory: %v", err)
		return err
	}

	nfsConfig := config.GetNfsConfig()
	err = nfs.ValidateClientTimeouts(nfsConfig)
	if err != nil {
		return err
	}

	nfsClientMetricsRegistry := mon.NewRegistry("nfs_client")
	nfsRefreshCertsPeriod, err := time.ParseDuration(
		nfsConfig.GetRefreshCertsPeriod(),
	)
	if err != nil {
		logging.Error(
			ctx,
			"Failed to parse NFS client RefreshCertsPeriod: %v",
			err,
		)
		return err
	}

	nfsTlsProvider, err := common.NewGrpcClientTlsProvider(
		ctx,
		nfsConfig.GetInsecure(),
		common.GrpcClientTlsProviderConfig{
			RootCertsFile: nfsConfig.GetRootCertsFile(),
			RefreshPeriod: nfsRefreshCertsPeriod,
		},
		nfsClientMetricsRegistry,
	)
	if err != nil {
		return err
	}

	var s3 *persistence.S3Client
	var s3Bucket string

	var backupS3 *backup.S3
	exportRegistry := newSnapshotExportRegistry(config, mon)
	backupConfig := config.GetSnapshotStorageBackupConfig()
	if backupConfig != nil {
		var s3Registry, backupRegistry metrics.Registry
		if exportRegistry != nil {
			s3Registry = exportRegistry.WithPrefix("s3").WithTags(map[string]string{
				"s3_role": "source", "resource_kind": "all",
			})
			backupRegistry = exportRegistry
		} else {
			s3Registry = mon.NewRegistry("backup_s3_client")
			backupRegistry = mon.NewRegistry("backup")
		}
		var s3Client *persistence.S3Client
		s3Client, err = persistence.NewS3ClientFromConfig(
			backupConfig.GetS3Config(),
			s3Registry,
			nil, // availabilityMonitoring
			creds,
		)
		if err != nil {
			return err
		}

		kekFile := backupConfig.GetKekFile()
		kekID := backupConfig.GetKekId()
		var kek []byte
		if len(kekFile) != 0 || len(kekID) != 0 {
			if len(kekFile) == 0 || len(kekID) == 0 {
				return fmt.Errorf(
					"set kek file and kek id together",
				)
			}

			kek, err = os.ReadFile(kekFile)
			if err != nil {
				return err
			}
		}

		backupS3, err = backup.NewS3(
			s3Client,
			backupConfig.GetS3Bucket(),
			backupConfig.GetS3KeyPrefix(),
			kekID,
			kek,
			performance.ConvertMiBsToBytes(
				backupConfig.GetUploadBandwidthMiBsPerHost(),
			),
			backupRegistry,
		)
		if err != nil {
			return err
		}
	}

	var restorationBackpuS3s []*backup.S3
	for index, readOnlyConfig := range config.GetReadOnlySnapshotStorageBackupConfigs() {
		reader, err := newBackupS3(readOnlyConfig, creds, mon.NewRegistry(fmt.Sprintf("read_only_backup_s3_client_%v", index)), mon.NewRegistry(fmt.Sprintf("read_only_backup_%v", index)), 0)
		if err != nil {
			return err
		}
		restorationBackpuS3s = append(restorationBackpuS3s, reader)
	}

	var backupReader backup.ObjectReader
	if len(restorationBackpuS3s) != 0 {
		readers := make([]backup.ObjectReader, 0, len(restorationBackpuS3s))
		for _, reader := range restorationBackpuS3s {
			readers = append(readers, reader)
		}
		backupReader, err = backup.NewMultiS3ObjectReader(readers)
		if err != nil {
			return err
		}
	} else if backupS3 != nil {
		backupReader = backupS3
	}

	dataplaneConfig := config.GetDataplaneConfig()
	if dataplaneConfig == nil {
		logging.Info(ctx, "Registering dataplane tasks")
		err = dataplane.Register(ctx, taskRegistry)
		if err != nil {
			logging.Error(ctx, "Failed to register dataplane tasks: %v", err)
			return err
		}

		err = scrubbing.Register(taskRegistry)
		if err != nil {
			logging.Error(ctx, "Failed to register scrubbing tasks: %v", err)
			return err
		}

		err = filesystem_snapshot.Register(taskRegistry)
		if err != nil {
			logging.Error(ctx, "Failed to register filesystem snapshot transfer tasks: %v", err)
			return err
		}
	} else {
		logging.Info(ctx, "Initializing YDB client for snapshot database")
		snapshotConfig := dataplaneConfig.GetSnapshotConfig()
		snapshotDB, err := persistence.NewYDBClient(
			ctx,
			snapshotConfig.GetPersistenceConfig(),
			ydbClientRegistry,
			persistence.WithCredentials(creds),
		)
		if err != nil {
			logging.Error(ctx, "Failed to initialize YDB client for snapshot database: %v", err)
			return err
		}
		defer snapshotDB.Close(ctx)

		s3Config := snapshotConfig.GetPersistenceConfig().GetS3Config()
		s3Bucket = snapshotConfig.GetS3Bucket()
		// TODO: remove when s3 will always be initialized.
		if s3Config != nil {
			s3MetricsRegistry := mon.NewRegistry("s3_client")

			availabilityMonitoringMetricsRegistry := mon.NewRegistry("availability_monitoring")
			availabilityMonitoringStorage := persistence.NewAvailabilityMonitoringStorage(
				config.TasksConfig,
				db,
			)
			successRateReportingInterval, err := time.ParseDuration(
				config.TasksConfig.GetAvailabilityMonitoringSuccessRateReportingPeriod(),
			)
			if err != nil {
				return err
			}

			availabilityMonitoring := persistence.NewAvailabilityMonitoring(
				ctx,
				"s3",
				hostname,
				successRateReportingInterval,
				availabilityMonitoringStorage,
				availabilityMonitoringMetricsRegistry,
			)
			defer availabilityMonitoring.Close()

			s3, err = persistence.NewS3ClientFromConfig(
				s3Config,
				s3MetricsRegistry,
				availabilityMonitoring,
				creds,
			)
			if err != nil {
				return err
			}
		}

		var migrationDstDB *persistence.YDBClient
		var migrationDstS3 *persistence.S3Client
		migrationDstSnapshotConfig := dataplaneConfig.GetMigrationDstSnapshotConfig()
		if migrationDstSnapshotConfig != nil {
			migrationYdbClientRegistry := mon.NewRegistry("migration_ydb_client")
			migrationDstDB, err = persistence.NewYDBClient(
				ctx,
				migrationDstSnapshotConfig.GetPersistenceConfig(),
				migrationYdbClientRegistry,
				persistence.WithCredentials(creds),
			)
			if err != nil {
				return err
			}
			defer migrationDstDB.Close(ctx)

			migrationDstS3Config := migrationDstSnapshotConfig.GetPersistenceConfig().GetS3Config()
			if migrationDstS3Config != nil {
				registry := mon.NewRegistry("migration_s3_client")
				migrationDstS3, err = persistence.NewS3ClientFromConfig(
					migrationDstS3Config,
					registry,
					nil, // availabilityMonitoring
					creds,
				)
				if err != nil {
					return err
				}
			}
		}

		err = initDataplane(
			ctx,
			config,
			disabledZones,
			mon,
			creds,
			newSnapshotStorageQuotaReporter,
			snapshotDB,
			taskRegistry,
			taskScheduler,
			nbsFactory,
			s3,
			migrationDstDB,
			migrationDstS3,
			backupS3,
			backupReader,
		)
		if err != nil {
			logging.Error(ctx, "Failed to initialize dataplane: %v", err)
			return err
		}

		filesystemConfig := dataplaneConfig.GetFilesystemConfig()
		persistenceConfig := filesystemConfig.GetPersistenceConfig()
		if filesystemConfig != nil && persistenceConfig != nil {
			if config.GetNfsConfig() == nil {
				logging.Fatal(ctx, "Empty nfs config with enabled dataplane nfs config is not allowed")
				return err
			}
			logging.Info(ctx, "Initializing filesystem dataplane")
			nfsDataplaneClientMetricsRegistry := mon.NewRegistry(
				"nfs_client_dataplane",
			)
			nfsSessionMetricsRegistry := mon.NewRegistry("nfs_session_dataplane")
			nfsFactory := nfs.NewFactoryWithCreds(
				ctx,
				config.GetNfsConfig(),
				creds,
				nfsDataplaneClientMetricsRegistry,
				nfsSessionMetricsRegistry,
				nfsTlsProvider,
			)

			filesystemDB, err := persistence.NewYDBClient(
				ctx,
				persistenceConfig,
				ydbClientRegistry,
				persistence.WithCredentials(creds),
			)
			if err != nil {
				logging.Error(ctx, "Failed to initialize YDB client for filesystem database: %v", err)
				return err
			}
			defer filesystemDB.Close(ctx)

			err = initFilesystemDataplane(
				ctx,
				config,
				taskRegistry,
				taskScheduler,
				nfsFactory,
				filesystemDB,
			)
			if err != nil {
				logging.Error(ctx, "Failed to initialize filesystem dataplane: %v", err)
				return err
			}
		}
	}

	closeExport, err := initSnapshotExport(
		ctx, config, exportRegistry, ydbClientRegistry, creds, taskRegistry,
		backupS3, db,
	)
	if err != nil {
		return err
	}
	defer closeExport()

	var serve func() error

	if config.GetGrpcConfig() != nil {
		logging.Info(ctx, "Initializing GRPC services")
		serve, err = initControlplane(
			ctx,
			config,
			disabledZones,
			mon,
			creds,
			newAuthorizer,
			db,
			taskStorage,
			taskRegistry,
			taskScheduler,
			nbsFactory,
			nfsClientMetricsRegistry,
			nfsTlsProvider,
			backupS3,
			restorationBackpuS3s,
		)
		if err != nil {
			logging.Error(ctx, "Failed to initialize GRPC services: %v", err)
			return err
		}
	}

	runnerMetricsRegistry := mon.NewRegistry("runners")

	controller := tasks.NewController(
		ctx,
		taskStorage,
		taskRegistry,
		runnerMetricsRegistry,
		config.GetTasksConfig(),
		hostname,
	)

	err = controller.StartRunners()
	if err != nil {
		logging.Error(ctx, "Failed to start runners: %v", err)
		return err
	}

	health.MonitorHealth(
		ctx,
		mon.NewRegistry("health"),
		db,
		nbsFactory,
		s3,
		s3Bucket,
		controller.HealthChangedCallback,
	)

	if serve != nil {
		logging.Info(ctx, "Serving requests")
		return serve()
	}

	select {}
}

////////////////////////////////////////////////////////////////////////////////

func ignoreSigpipe() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGPIPE)
}
