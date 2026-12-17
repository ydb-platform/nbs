import logging
import os
import time
import typing
import urllib.request
import urllib.error

from collections import defaultdict

from yatest.common import process

from cloud.storage.core.tools.common.python.daemon import Daemon
from cloud.tasks.test.common.processes import register_process, kill_processes
from contrib.ydb.tests.library.harness.kikimr_runner import get_unique_path_for_current_test, ensure_path_exists
import contrib.ydb.tests.library.common.yatest_common as yatest_common


logger = logging.getLogger()

CLIENT_CONFIG_TEMPLATE = """
Host: "{hostname}"
Port: {port}
ServerCertFile: "{cert_file}"
LoggingConfig: <
    LoggingStderr: <>
    Level: LEVEL_ERROR
>
"""

CONTROLPLANE_CONFIG_TEMPLATE = """
GrpcConfig: <
    Port: {port}
    Certs: <
        CertFile: "{cert_file}"
        PrivateKeyFile: "{private_key_file}"
    >
    Hostname: "{hostname}"
    KeepAlive: <>
>
TasksConfig: <
    TaskPingPeriod: "1s"
    PollForTaskUpdatesPeriod: "1s"
    PollForTasksPeriodMin: "1s"
    PollForTasksPeriodMax: "2s"
    PollForStallingTasksPeriodMin: "2s"
    PollForStallingTasksPeriodMax: "4s"
    TaskStallingTimeout: "5s"
    TaskWaitingTimeout: "3s"
    ScheduleRegularTasksPeriodMin: "2s"
    ScheduleRegularTasksPeriodMax: "4s"
    RunnersCount: 30
    StalkingRunnersCount: 10
    EndedTaskExpirationTimeout: "2000s"
    ClearEndedTasksTaskScheduleInterval: "11s"
    ClearEndedTasksLimit: 10
    MaxRetriableErrorCount: 1000
    MaxPanicCount: 1
    HangingTaskTimeout: "24h"
    InflightHangingTaskTimeout: "100s"
    StallingHangingTaskTimeout: "30m"
>
{nfs_config}
FilestoreCellsConfig: <
    CellSelectionPolicy: FIRST_IN_CONFIG
    FolderAllowList: [
        "folder-with-cells"
    ]
    Cells: <
        key: "zone-a"
        value: <Cells: ["zone-a"]>
    >
    Cells: <
        key: "zone-b"
        value: <Cells: ["zone-b"]>
    >
    Cells: <
        key: "zone-c"
        value: <Cells: ["zone-c-shard1", "zone-c"]>
    >
>
FilesystemConfig: <
    DeletedFilesystemExpirationTimeout: "1s"
    ClearDeletedFilesystemsTaskScheduleInterval: "2s"
>
FilesystemSnapshotsConfig: <
    DeletedExpirationTimeout: "1s"
    ClearDeletedTaskScheduleInterval: "2s"
>
NbsConfig: <
    Zones: <
        key: "zone-a"
        value: <
            Endpoints: [
                "localhost:{nbs_port}",
                "localhost:{nbs_port}"
            ]
        >
    >
    Zones: <
        key: "zone-b"
        value: <
            Endpoints: [
                "localhost:{nbs2_port}",
                "localhost:{nbs2_port}"
            ]
        >
    >
    Zones: <
        key: "zone-c"
        value: <
            Endpoints: [
                "localhost:{nbs3_port}",
                "localhost:{nbs3_port}"
            ]
        >
    >
    Zones: <
        key: "no_dataplane"
        value: <
            Endpoints: [
                "localhost:{nbs2_port}",
                "localhost:{nbs2_port}"
            ]
        >
    >
    Zones: <
        key: "zone-d"
        value: <
            Endpoints: [
                "localhost:{nbs4_port}",
                "localhost:{nbs4_port}"
            ]
        >
    >
    Zones: <
        key: "zone-d-shard1"
        value: <
            Endpoints: [
                "localhost:{nbs5_port}",
                "localhost:{nbs5_port}"
            ]
        >
    >
    RootCertsFile: "{root_certs_file}"
    GrpcKeepAlive: <>
    UseGZIPCompression: true
    DiscoveryClientUseRand2Balancing: {nbs_client_use_rand2_balancing}
>
CellsConfig: <
    CellSelectionPolicy: {cell_selection_policy}
    Cells: <
        key: "zone-a"
        value: <
            Cells: [
                "zone-a"
            ]
        >
    >
    Cells: <
        key: "zone-b"
        value: <
            Cells: [
                "zone-b"
            ]
        >
    >
    Cells: <
        key: "zone-c"
        value: <
            Cells: [
                "zone-c"
            ]
        >
    >
    Cells: <
        key: "no_dataplane"
        value: <
            Cells: [
                "no_dataplane"
            ]
        >
    >
    Cells: <
        key: "zone-d"
        value: <
            Cells: [
                "zone-d-shard1",
                "zone-d"
            ]
        >
    >
    ScheduleCollectClusterCapacityTask: false
>
DisksConfig: <
    DeletedDiskExpirationTimeout: "{deleted_disk_expiration_timeout}"
    ClearDeletedDisksTaskScheduleInterval: "2s"
    EndedMigrationExpirationTimeout: "30s"
    # Overlay Disk Registry based disks are disabled (as in production) except
    # for a dedicated folder, see
    # TestDiskServiceCreateOverlaySsdNonreplDiskFromPooledImage.
    OverlayDiskRegistryBasedDisksFolderIdAllowList: "overlay-dr-folder"
    # Disk Registry based disks created from pooled images are filled from base
    # disks instead of snapshot storage.
    EnableDiskRegistryBasedDisksCreationFromBaseDisks: true
    CreationAndDeletionAllowedOnlyForDisksWithIdPrefix: "{creation_and_deletion_allowed_only_for_disks_with_id_prefix}"
    DisableDiskRegistryBasedDisks: {disable_disk_registry_based_disks}
    DiskRegistryBasedDisksFolderIdAllowList: "folder"
    DiskRegistryBasedDisksFolderIdAllowList: "another-folder"
    DiskRegistryBasedDisksFolderIdAllowList: "encrypted-folder"
    DiskRegistryBasedDisksFolderIdAllowList: "overlay-dr-folder"
>
PoolsConfig: <
    MaxActiveSlots: 10
    MaxBaseDisksInflight: 3
    MaxBaseDiskUnits: 100
    TakeBaseDisksToScheduleParallelism: 10
    ScheduleBaseDisksTaskScheduleInterval: "10s"
    DeleteBaseDisksTaskScheduleInterval: "10s"
    CloudId: "cloud"
    FolderId: "pools"
    DeleteBaseDisksLimit: 100
    DeletedBaseDiskExpirationTimeout: "1s"
    ClearDeletedBaseDisksTaskScheduleInterval: "1s"
    ReleasedSlotExpirationTimeout: "{released_slot_expiration_timeout}"
    ClearReleasedSlotsTaskScheduleInterval: "1s"
    ConvertToImageSizedBaseDiskThreshold: 10
    ConvertToDefaultSizedBaseDiskThreshold: 30
    OptimizeBaseDisksTaskScheduleInterval: "10s"
    MinOptimizedPoolAge: "1s"
    BaseDiskIdPrefix: "{base_disk_id_prefix}"
    BaseDiskIdleTTL: "1m"
    # TODO: remove after deployment of this version is finished.
    HoldBaseDisksWithInflightDependents: true
    UseReadyBaseDiskAsSrc: true
>
ImagesConfig: <
    DeletedImageExpirationTimeout: "1s"
    ClearDeletedImagesTaskScheduleInterval: "2s"
    S3DefaultStorageClass: "{image_s3_default_storage_class}"
    DefaultDiskPoolConfigs: [
        <
            ZoneId: "zone-a"
            Capacity: 0
        >,
        <
            ZoneId: "zone-b"
            Capacity: 1
        >,
        <
            ZoneId: "zone-c"
            Capacity: 0
        >,
        <
            ZoneId: "zone-d"
            Capacity: 0
        >,
        <
            ZoneId: "zone-d-shard1"
            Capacity: 0
        >
    ]
    RetryBrokenDRBasedDiskCheckpoint: {retry_broken_disk_registry_based_disk_checkpoint}
    UseS3Percentage: {image_use_s3_percentage}
    {image_backup_schedule}
>
SnapshotsConfig: <
    DeletedSnapshotExpirationTimeout: "1s"
    ClearDeletedSnapshotsTaskScheduleInterval: "2s"
    UseS3Percentage: {use_s3_percentage}
    {snapshot_backup_schedule_config}
    UseProxyOverlayDisk: true
    RetryBrokenDRBasedDiskCheckpoint: {retry_broken_disk_registry_based_disk_checkpoint}
    {snapshot_backup_schedule}
>
LoggingConfig: <
    LoggingStderr: <>
    Level: LEVEL_DEBUG
>
MonitoringConfig: <
    Port: {monitoring_port}
    RestartsCountFile: "{restarts_count_file}"
>
AuthConfig: <
    DisableAuthorization: false
    MetadataUrl: "{metadata_url}"
    AccessServiceEndpoint: "localhost:{access_service_port}"
    CertFile: "{root_certs_file}"
    ConnectionTimeout: "2s"
    RetryCount: 7
    PerRetryTimeout: "2s"
    FolderId: "DiskManagerFolderId"
>
PersistenceConfig: <
    Endpoint: "localhost:{ydb_port}"
    Database: "/Root"
    RootPath: "disk_manager/recipe"
>
PlacementGroupConfig: <
    DeletedPlacementGroupExpirationTimeout: "1s"
    ClearDeletedPlacementGroupsTaskScheduleInterval: "2s"
>
ProxyOverlayDiskIdPrefix: "{proxy_overlay_disk_id_prefix}"
"""

S3_CONFIG_TEMPLATE = """
S3Config: <
    Endpoint: "http://localhost:{s3_port}"
    Region: "test"
    CredentialsFilePath: "{s3_credentials_file}"
>
"""

DATAPLANE_CONFIG_TEMPLATE = """
TasksConfig: <
    ZoneIds: ["zone-a", "zone-b", "zone-c", "zone-d", "zone-d-shard1"]
    TaskPingPeriod: "1s"
    PollForTaskUpdatesPeriod: "1s"
    PollForTasksPeriodMin: "1s"
    PollForTasksPeriodMax: "2s"
    PollForStallingTasksPeriodMin: "2s"
    PollForStallingTasksPeriodMax: "4s"
    TaskStallingTimeout: "5s"
    TaskWaitingTimeout: "3s"
    ScheduleRegularTasksPeriodMin: "2s"
    ScheduleRegularTasksPeriodMax: "4s"
    RunnersCount: 30
    StalkingRunnersCount: 10
    EndedTaskExpirationTimeout: "2000s"
    ClearEndedTasksTaskScheduleInterval: "11s"
    ClearEndedTasksLimit: 10
    MaxRetriableErrorCount: 1000
    MaxPanicCount: 1
    HangingTaskTimeout: "24h"
    InflightHangingTaskTimeout: "100s"
    StallingHangingTaskTimeout: "30m"
>
NbsConfig: <
    Zones: <
        key: "zone-a"
        value: <
            Endpoints: [
                "localhost:{nbs_port}",
                "localhost:{nbs_port}"
            ]
        >
    >
    Zones: <
        key: "zone-b"
        value: <
            Endpoints: [
                "localhost:{nbs2_port}",
                "localhost:{nbs2_port}"
            ]
        >
    >
    Zones: <
        key: "zone-c"
        value: <
            Endpoints: [
                "localhost:{nbs3_port}",
                "localhost:{nbs3_port}"
            ]
        >
    >
    Zones: <
        key: "zone-d"
        value: <
            Endpoints: [
                "localhost:{nbs4_port}",
                "localhost:{nbs4_port}"
            ]
        >
    >
    Zones: <
        key: "zone-d-shard1"
        value: <
            Endpoints: [
                "localhost:{nbs5_port}",
                "localhost:{nbs5_port}"
            ]
        >
    >
    RootCertsFile: "{root_certs_file}"
    GrpcKeepAlive: <>
    UseGZIPCompression: true
    SessionRediscoverPeriodMin: "20s"
    SessionRediscoverPeriodMax: "30s"
    DiscoveryClientUseRand2Balancing: {nbs_client_use_rand2_balancing}
>
{nfs_config}
LoggingConfig: <
    LoggingStderr: <>
    Level: LEVEL_DEBUG
>
MonitoringConfig: <
    Port: {monitoring_port}
    RestartsCountFile: "{restarts_count_file}"
>
AuthConfig: <
    MetadataUrl: "{metadata_url}"
>
PersistenceConfig: <
    Endpoint: "localhost:{ydb_port}"
    Database: "/Root"
    RootPath: "disk_manager/recipe"
>
DataplaneConfig: <
    SnapshotConfig: <
        PersistenceConfig: <
            Endpoint: "localhost:{dataplane_ydb_port}"
            Database: "/Root"
            {s3_config}
        >
        ChunkBlobsTableShardCount: 1
        ChunkMapTableShardCount: 1
        ExternalBlobsMediaKind: "ssd"
        DeleteWorkerCount: 10
        ShallowCopyWorkerCount: 10
        ShallowCopyInflightLimit: 100
        ChunkCompression: "lz4"
        {snapshot_restore_storage_config}
        S3Bucket: "snapshot"
        ChunkBlobsS3KeyPrefix: "snapshot/chunks"
    >
    {snapshot_restore_config}
    ReaderCount: 50
    WriterCount: 50
    ChunksInflightLimit: 100
    SnapshotCollectionTimeout: "{snapshot_collection_timeout}"
    CollectSnapshotsTaskScheduleInterval: "2s"
    SnapshotCollectionInflightLimit: 10
{migration_config}
{filesystem_dataplane_config}
>
ProxyOverlayDiskIdPrefix: "{proxy_overlay_disk_id_prefix}"
"""

MIGRATION_CONFIG_TEMPLATE = """
    MigrationDstSnapshotConfig: <
        PersistenceConfig: <
            Endpoint: "localhost:{migration_dst_ydb_port}"
            Database: "/Root"
            {s3_config}
        >
        ChunkBlobsTableShardCount: 1
        ChunkMapTableShardCount: 1
        ExternalBlobsMediaKind: "ssd"
        DeleteWorkerCount: 10
        ShallowCopyWorkerCount: 10
        ShallowCopyInflightLimit: 100
        ChunkCompression: "lz4"
        S3Bucket: "snapshot"
        ChunkBlobsS3KeyPrefix: "snapshot/chunks"
    >
    MigratingSnapshotsInflightLimit: {migrating_snapshots_inflight_limit}
"""

FILESYSTEM_DATAPLANE_CONFIG_TEMPLATE = """
    FilesystemConfig: <
        PersistenceConfig: <
            Endpoint: "localhost:{ydb_port}"
            Database: "/Root"
            RootPath: "disk_manager/recipe/filesystem"
        >
        ScrubbingConfig: <
            TraversalConfig: <
            >
            ListNodesMaxBytes: {list_nodes_max_bytes}
{regular_scrubbing_config}
        >
        SnapshotConfig: <
            TraversalConfig: <
                TraversalWorkersCount: 100
            >
            ListNodesMaxBytes: {snapshot_list_nodes_max_bytes}
            SnapshotCollectionTimeout: "1s"
            CollectSnapshotsTaskScheduleInterval: "1s"
        >
    >
"""


NFS_CONFIG_TEMPLATE = """
NfsConfig: <
    Zones: <
        key: "zone-a"
        value: <
            Endpoints: [
                "localhost:{nfs_port}",
                "localhost:{nfs_port}"
            ]
        >
    >
    Zones: <
        key: "zone-b"
        value: <
            Endpoints: [
                "localhost:{nfs_port}",
                "localhost:{nfs_port}"
            ]
        >
    >
    Zones: <
        key: "zone-c"
        value: <
            Endpoints: [
                "localhost:{nfs2_port}",
                "localhost:{nfs2_port}"
            ]
        >
    >
    Zones: <
        key: "zone-c-shard1"
        value: <
            Endpoints: [
                "localhost:{nfs3_port}",
                "localhost:{nfs3_port}"
            ]
        >
    >
    RootCertsFile: "{root_certs_file}"
>
"""

SERVICE_NAME = "disk_manager"


class Metric(typing.NamedTuple):
    name: str
    labels: dict[str, str]
    value: float


class DiskManagerServer(Daemon):

    def __init__(self,
                 config_file,
                 working_dir,
                 disk_manager_binary_path,
                 with_nemesis,
                 restart_timings_file,
                 min_restart_period_sec: int = 5,
                 max_restart_period_sec: int = 30):

        if with_nemesis:
            nemesis_binary_path = yatest_common.binary_path(
                "cloud/tasks/test/nemesis/nemesis"
            )
            internal_command = disk_manager_binary_path + " --config " + config_file
            command = [nemesis_binary_path]
            command += [
                "--cmd",
                internal_command,
                "--min-restart-period-sec",
                str(min_restart_period_sec),
                "--max-restart-period-sec",
                str(max_restart_period_sec),
                "--restart-timings-file",
                restart_timings_file,
            ]
        else:
            command = [disk_manager_binary_path]
            command += ["--config", config_file]

        super(DiskManagerServer, self).__init__(
            commands=[command],
            cwd=working_dir,
            service_name=SERVICE_NAME)


class DiskManagerLauncher:

    def __init__(
        self,
        hostname,
        ydb_port,
        nbs_port,
        nbs2_port,
        nbs3_port,
        nbs4_port,
        nbs5_port,
        metadata_url,
        root_certs_file,
        idx,
        is_dataplane,
        disk_manager_binary_path,
        with_nemesis,
        nfs_port=None,
        nfs2_port=None,
        nfs3_port=None,
        access_service_port=None,
        cert_file=None,
        cert_key_file=None,
        s3_port=None,
        s3_credentials_file=None,
        min_restart_period_sec: int = 5,
        max_restart_period_sec: int = 30,
        base_disk_id_prefix="",
        proxy_overlay_disk_id_prefix="proxy-",
        creation_and_deletion_allowed_only_for_disks_with_id_prefix="",
        disable_disk_registry_based_disks=False,
        dataplane_ydb_port=None,
        migration_dst_ydb_port=None,
        migration_dst_s3_port=None,
        migration_dst_s3_credentials_file=None,
        migrating_snapshots_inflight_limit=None,
        snapshot_collection_timeout="1s",
        retry_broken_disk_registry_based_disk_checkpoint=False,
        cell_selection_policy="FIRST_IN_CONFIG",
        filesystem_dataplane_enabled=False,
        list_nodes_max_bytes=0,
        snapshot_list_nodes_max_bytes=100,
        scrubbing_config_content="",
        image_s3_default_storage_class="",
        backup_s3_port=None,
        backup_s3_credentials_file=None,
        # 100s is long enough in tests with concurrent resource creation and deletion to prevent
        # creating an already deleted resourse (see #5539).
        deleted_disk_expiration_timeout="100s",
        released_slot_expiration_timeout="100s",
        # Controlplane only, the proto default is used when None.
        backup_schedule_interval=None,
        nbs_client_use_rand2_balancing=False,
        # Appended to the server config before the database is initialized.
        extra_config="",
        snapshot_backup_enabled=False,
        snapshot_backup_schedule_interval=None,
    ):
        self.__idx = idx

        self.__port_manager = yatest_common.PortManager()
        self.__port = self.__port_manager.get_port()
        self.__monitoring_port = self.__port_manager.get_port()

        working_dir = get_unique_path_for_current_test(
            output_path=yatest_common.output_path(),
            sub_folder=""
        )
        ensure_path_exists(working_dir)

        self.__restarts_count_file = os.path.join(working_dir, 'restarts_count_{}.txt'.format(idx))
        restart_timings_file = os.path.join(working_dir, 'restart_timings_{}.txt'.format(idx))
        with open(self.__restarts_count_file, 'w') as f:
            if idx % 2 == 0:
                f.write(str(idx))
            else:
                # test empty restarts count file
                pass

        config_file_suffix = "dataplane" if is_dataplane else "controlplane"
        self.config_file = os.path.join(
            working_dir,
            'disk_manager_config_{}_{}.txt'.format(config_file_suffix, idx)
        )
        self.client_config_file = os.path.join(
            working_dir,
            'disk_manager_client_config_{}.txt'.format(idx)
        )
        self.__server_config = None
        snapshot_backup_config = ""
        snapshot_restore_config = ""
        if snapshot_backup_enabled:
            store_config = S3_CONFIG_TEMPLATE.format(
                s3_port=s3_port,
                s3_credentials_file=s3_credentials_file,
            ) + 'S3Bucket: "snapshot"\nS3KeyPrefix: "backup"\n'
            snapshot_backup_config = "SnapshotStorageBackupConfig: <\n" + store_config + ">\n"
            snapshot_restore_config = (
                'BackupChunksTaskScheduleInterval: "1s"\n'
                "BackupSnapshotDataBatchSize: 1\n"
                "RestoreSnapshotDataBatchSize: 1\n"
            )
        if is_dataplane:
            with open(self.config_file, "w") as f:
                f.write(DATAPLANE_CONFIG_TEMPLATE.format(
                    snapshot_restore_config=snapshot_restore_config,
                    snapshot_restore_storage_config=(
                        'ChunkBlobsTableName: "chunk_blobs_v2" ChunkBlobsStoreExternalBlobs: false'
                        if snapshot_backup_enabled else ""
                    ),
                    root_certs_file=root_certs_file,
                    nbs_port=nbs_port,
                    nbs2_port=nbs2_port,
                    nbs3_port=nbs3_port,
                    nbs4_port=nbs4_port,
                    nbs5_port=nbs5_port,
                    monitoring_port=self.__monitoring_port,
                    restarts_count_file=self.__restarts_count_file,
                    metadata_url=metadata_url,
                    ydb_port=ydb_port,
                    s3_config="" if s3_port is None else S3_CONFIG_TEMPLATE.format(
                        s3_port=s3_port,
                        s3_credentials_file=s3_credentials_file,
                    ),
                    proxy_overlay_disk_id_prefix=proxy_overlay_disk_id_prefix,
                    nbs_client_use_rand2_balancing="true" if nbs_client_use_rand2_balancing else "false",
                    dataplane_ydb_port=dataplane_ydb_port if dataplane_ydb_port is not None else ydb_port,
                    snapshot_collection_timeout=snapshot_collection_timeout,
                    migration_config="" if migration_dst_ydb_port is None else MIGRATION_CONFIG_TEMPLATE.format(
                        migration_dst_ydb_port=migration_dst_ydb_port,
                        s3_config="" if migration_dst_s3_port is None else S3_CONFIG_TEMPLATE.format(
                            s3_port=migration_dst_s3_port,
                            s3_credentials_file=migration_dst_s3_credentials_file,
                        ),
                        migrating_snapshots_inflight_limit=migrating_snapshots_inflight_limit,
                    ),
                    filesystem_dataplane_config="" if not filesystem_dataplane_enabled else FILESYSTEM_DATAPLANE_CONFIG_TEMPLATE.format(
                        ydb_port=ydb_port,
                        list_nodes_max_bytes=list_nodes_max_bytes,
                        snapshot_list_nodes_max_bytes=snapshot_list_nodes_max_bytes,
                        regular_scrubbing_config=scrubbing_config_content,
                    ),
                    nfs_config=NFS_CONFIG_TEMPLATE.format(
                        nfs_port=nfs_port,
                        nfs2_port=nfs2_port,
                        nfs3_port=nfs3_port,
                        root_certs_file=root_certs_file,
                    ),
                ) + extra_config + snapshot_backup_config)
        else:
            with open(self.client_config_file, "w") as f:
                f.write(
                    CLIENT_CONFIG_TEMPLATE.format(
                        hostname="localhost",
                        port=self.__port,
                        cert_file=cert_file,
                    )
                )
            image_use_s3_percentage = "0"
            if image_s3_default_storage_class:
                image_use_s3_percentage = "100"

            with open(self.config_file, "w") as f:
                self.__server_config = CONTROLPLANE_CONFIG_TEMPLATE.format(
                    port=self.__port,
                    hostname=hostname,
                    cert_file=cert_file,
                    private_key_file=cert_key_file,
                    root_certs_file=root_certs_file,
                    nfs_config=NFS_CONFIG_TEMPLATE.format(
                        nfs_port=nfs_port,
                        nfs2_port=nfs2_port,
                        nfs3_port=nfs3_port,
                        root_certs_file=root_certs_file,
                    ),
                    nbs_port=nbs_port,
                    nbs2_port=nbs2_port,
                    nbs3_port=nbs3_port,
                    nbs4_port=nbs4_port,
                    nbs5_port=nbs5_port,
                    monitoring_port=self.__monitoring_port,
                    restarts_count_file=self.__restarts_count_file,
                    metadata_url=metadata_url,
                    access_service_port=access_service_port,
                    ydb_port=ydb_port,
                    base_disk_id_prefix=base_disk_id_prefix,
                    proxy_overlay_disk_id_prefix=proxy_overlay_disk_id_prefix,
                    creation_and_deletion_allowed_only_for_disks_with_id_prefix=creation_and_deletion_allowed_only_for_disks_with_id_prefix,
                    disable_disk_registry_based_disks="true" if disable_disk_registry_based_disks else "false",
                    nbs_client_use_rand2_balancing="true" if nbs_client_use_rand2_balancing else "false",
                    use_s3_percentage="0" if s3_port is None else "100",
                    snapshot_backup_schedule_config=(
                        'ScheduleBackupSnapshotTasksScheduleInterval: "{}"'.format(
                            snapshot_backup_schedule_interval,
                        )
                        if snapshot_backup_schedule_interval is not None else ""
                    ),
                    retry_broken_disk_registry_based_disk_checkpoint=retry_broken_disk_registry_based_disk_checkpoint,
                    cell_selection_policy=cell_selection_policy,
                    image_s3_default_storage_class=image_s3_default_storage_class,
                    image_use_s3_percentage=image_use_s3_percentage,
                    deleted_disk_expiration_timeout=deleted_disk_expiration_timeout,
                    released_slot_expiration_timeout=released_slot_expiration_timeout,
                    image_backup_schedule="" if backup_schedule_interval is None else (
                        f'ScheduleBackupImageTasksScheduleInterval: "{backup_schedule_interval}"'
                    ),
                    snapshot_backup_schedule="" if backup_schedule_interval is None else (
                        f'ScheduleBackupSnapshotTasksScheduleInterval: "{backup_schedule_interval}"'
                    ),
                ) + extra_config + snapshot_backup_config
                f.write(self.__server_config)

        if backup_s3_port is not None:
            if not is_dataplane:
                with open(self.config_file) as f:
                    config = f.read()
                restore_settings = (
                    "\n    RestoreMetadataWorkerCount: 2"
                    "\n    RestoreMetadataBatchSize: 1"
                )
                for message in ("ImagesConfig", "SnapshotsConfig"):
                    config = config.replace(
                        message + ": <",
                        message + ": <" + restore_settings,
                        1,
                    )
                self.__server_config = config
                with open(self.config_file, "w") as f:
                    f.write(config)
            backup_configs = [
                ("SnapshotStorageBackupConfig",
                 "metadata-backup", "restore-metadata-tests"),
                ("ReadOnlySnapshotStorageBackupConfigs",
                 "metadata-backup", "restore-metadata-tests"),
                ("ReadOnlySnapshotStorageBackupConfigs",
                 "metadata-read-only-1", "read-only-metadata"),
                ("ReadOnlySnapshotStorageBackupConfigs",
                 "metadata-read-only-2", "read-only-metadata"),
            ]
            with open(self.config_file, "a") as f:
                for message, bucket, prefix in backup_configs:
                    f.write("""
{message}: <
    S3Config: <
        Endpoint: "http://localhost:{port}"
        Region: "test"
        CredentialsFilePath: "{credentials}"
    >
    S3Bucket: "{bucket}"
    S3KeyPrefix: "{prefix}"
>
""".format(
                        message=message,
                        port=backup_s3_port,
                        credentials=backup_s3_credentials_file,
                        bucket=bucket,
                        prefix=prefix,
                    ))

        init_database_command = [
            yatest_common.binary_path(
                "cloud/disk_manager/cmd/disk-manager-init-db/disk-manager-init-db"
            ),
            "--config",
            self.config_file,
        ]

        attempts_left = 20
        while True:
            try:
                process.execute(init_database_command)
                break
            except yatest_common.ExecutionError as e:
                logger.error("init_database_command=%s failed with error=%s", init_database_command, e)

                attempts_left -= 1
                if attempts_left == 0:
                    raise e

                time.sleep(1)
                continue

        self.__daemon = DiskManagerServer(
            self.config_file,
            working_dir,
            disk_manager_binary_path,
            with_nemesis,
            restart_timings_file,
            min_restart_period_sec=min_restart_period_sec,
            max_restart_period_sec=max_restart_period_sec,
        )

    @property
    def disk_manager(self):
        return self.__daemon

    def start(self):
        self.__daemon.start()
        register_process(SERVICE_NAME, self.__daemon.pid)

    def stop_daemon(self):
        self.__daemon.stop()

    def kill_daemon(self):
        self.__daemon.kill()

    @staticmethod
    def stop():
        kill_processes(SERVICE_NAME)

    @property
    def port(self):
        return self.__port

    @property
    def server_config(self):
        return self.__server_config

    @property
    def monitoring_port(self):
        return self.__monitoring_port

    @property
    def pid(self) -> int:
        return self.__daemon.pid

    def get_metrics(self) -> defaultdict[str, list['Metric']]:
        """
        Get metrics from the disk manager server.
        Parses metrics in prometheus format e.g.

        ydb_go_sdk_ydb_table_pool_inflight{component="ydb"} 0
        # HELP ydb_go_sdk_ydb_table_pool_inflight_latency
        """
        result = defaultdict(list)
        data = ""
        try:
            with urllib.request.urlopen(f"http://localhost:{self.__monitoring_port}/metrics/") as response:
                data = response.read().decode()
        except urllib.error.URLError:
            return result
        except ConnectionError:
            return result

        for line in data.splitlines():
            if not line:
                continue
            if line.startswith("#"):
                continue

            selector, value = line.split(" ", 2)
            name, labels = selector.split("{", 1)
            labels = labels.rstrip("}")
            labels = dict(
                label.split("=") for label in labels.split(",")
            )
            result[name] += [Metric(name, labels, float(value))]

        return result
