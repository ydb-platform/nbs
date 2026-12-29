import json
import time
import pytest
import uuid

import yatest.common as common

from cloud.blockstore.config.client_pb2 import TClientConfig
from cloud.blockstore.config.server_pb2 import (
    TServerAppConfig,
    TServerConfig,
    TKikimrServiceConfig,
)
from cloud.blockstore.config.storage_pb2 import CT_LOAD
from cloud.blockstore.tests.python.lib.config import storage_config_with_default_limits
from cloud.blockstore.tests.python.lib.client import NbsClient
from cloud.blockstore.tests.python.lib.loadtest_env import LocalLoadTest
from cloud.blockstore.tests.python.lib.test_base import (
    thread_count,
    run_test,
    get_restart_interval,
)
from cloud.storage.core.config.features_pb2 import TFeaturesConfig
from cloud.storage.core.protos.endpoints_pb2 import EEndpointStorageType


def default_storage_config():
    storage = storage_config_with_default_limits()

    storage.SSDCompactionType = CT_LOAD
    storage.HDDCompactionType = CT_LOAD
    storage.V1GarbageCompactionEnabled = True
    storage.DiskPrefixLengthWithBlockChecksumsInBlobs = 1 << 30
    storage.CheckBlockChecksumsInBlobsUponRead = True
    storage.VerifyRecreatedBlobMetasOnCleanup = True
    storage.FreshChannelWriteRequestsEnabled = True
    storage.FreshChannelZeroRequestsEnabled = True
    storage.BatchCompactionEnabled = True
    storage.WriteRequestBatchingEnabled = True
    storage.IncrementalCompactionEnabled = True
    storage.WriteBlobThresholdSSD = 262144
    storage.WriteBlobThreshold = 2097152

    return storage


def storage_config_with_garbage_batch_compaction():
    storage = default_storage_config()
    storage.GarbageCompactionRangeCountPerRun = 20
    storage.CompactionGarbageThreshold = 20
    storage.CompactionRangeGarbageThreshold = 999999
    storage.SSDMaxBlobsPerRange = 5
    storage.HDDMaxBlobsPerRange = 5

    return storage


def storage_config_with_incremental_compaction_and_patching():
    storage = default_storage_config()
    storage.BlobPatchingEnabled = True
    # checksums are currently not supported for patched blobs
    storage.DiskPrefixLengthWithBlockChecksumsInBlobs = 0
    storage.CheckBlockChecksumsInBlobsUponRead = False

    return storage


def storage_config_with_multiple_partitions(max_partitions):
    storage = default_storage_config()
    storage.BytesPerPartition = 4096
    storage.BytesPerPartitionSSD = 4096
    storage.MultipartitionVolumesEnabled = True
    storage.MaxPartitionsPerVolume = max_partitions

    return storage


def default_storage_config_with_multipartition_volumes_feature():
    storage = default_storage_config()
    storage.MultipartitionVolumesEnabled = True

    return storage


def features_config_with_incremental_compaction():
    config = TFeaturesConfig()

    config.Features.add()
    config.Features[0].Name = "IncrementalCompaction"
    config.Features[0].Whitelist.CloudIds.append("test_cloud")

    return config


def storage_config_with_fresh_blocks_writer_enabled(enabled):
    storage = default_storage_config()
    storage.FreshBlocksWriterEnabled = enabled

    return storage


def storage_config_with_read_block_mask_on_compaction_optimization_enabled(enabled):
    storage = default_storage_config()
    storage.SplitCompactionTxEnabled = enabled
    storage.ReadBlockMaskOnCompactionOptimizationEnabled = enabled

    return storage


def storage_config_with_mixed_index_cache_enabled():
    storage = default_storage_config()
    storage.MixedIndexCacheV1Enabled = True

    return storage


def storage_config_with_adding_unconfirmed_blobs_enabled():
    storage = default_storage_config()
    storage.AddingUnconfirmedBlobsEnabled = True
    # checksums are currently not supported for unconfirmed blobs
    storage.DiskPrefixLengthWithBlockChecksumsInBlobs = 0
    storage.CheckBlockChecksumsInBlobsUponRead = False

    return storage


def ordinary_prod_storage_config():
    storage = default_storage_config()
    storage.HDDMaxBlobsPerRange = 5
    storage.VerifyRecreatedBlobMetasOnCleanup = True

    return storage


def storage_config_with_compaction_merged_blob_threshold_hdd(block_size=4096):
    storage = ordinary_prod_storage_config()
    storage.HDDMaxBlobsPerRange = 5
    storage.CompactionMergedBlobThresholdHDD = 1025 * block_size

    return storage


def storage_config_with_ignoring_zeroed_compaction_enabled():
    storage = default_storage_config()
    storage.IgnoringZeroedCompactionEnabled = True

    return storage


def storage_config_with_mixed_blocks_filter_enabled():
    storage = ordinary_prod_storage_config()
    storage.MixedBlocksFilterEnabled = True

    storage.MixedBlocksFilterRangesToLoadPerTx = 1
    storage.MixedBlocksFilterAllowedCpuTimePerSecond = 1000

    return storage


def storage_config_with_new_features_enabled():
    storage = ordinary_prod_storage_config()
    storage.ReadBlockMaskOnCompactionOptimizationEnabled = True
    storage.FreshBlocksWriterEnabled = True
    storage.IgnoringZeroedCompactionEnabled = True

    storage.MixedBlocksFilterEnabled = True

    storage.MixedBlocksFilterRangesToLoadPerTx = 1
    storage.MixedBlocksFilterAllowedCpuTimePerSecond = 1000

    return storage


def storage_config_with_use_recreated_blob_metas_on_cleanup_enabled():
    storage = ordinary_prod_storage_config()
    storage.UseRecreatedBlobMetasOnCleanup = True

    return storage


def storage_config_with_checkpoint_aware_cleanup_enabled(max_partitions):
    storage = storage_config_with_multiple_partitions(max_partitions)
    storage.CheckpointAwareCleanupEnabled = True

    return storage


def storage_config_with_blob_count_compaction():
    storage = default_storage_config()
    storage.CompactionGarbageThreshold = 20
    storage.MaxSkippedBlobsDuringCompactionHDD = 0
    storage.MultipartitionVolumesEnabled = True
    storage.FreshChannelCountSSD = 2
    storage.FreshBlocksWriterEnabled = True
    storage.ReadBlockMaskOnCompactionOptimizationEnabled = True
    storage.SSDMaxBlobsPerRange = 10
    storage.MaxBlobsToCleanup = 3000
    storage.CompactionMergedBlobThresholdHDD = 2097152
    storage.MaxCompactionRangesLoadingPerTx = 100000
    storage.TrimFreshLogTimeout = 3000
    storage.CollectGarbageTimeoutSSD = 3000
    storage.CollectGarbageTimeoutHDD = 3000
    storage.SplitByCompactionRangeMaxBlobCount = 4
    storage.MaxCompactionDelay = 1000
    storage.CompactionScoreLimitForThrottling = 0
    storage.IgnoringZeroedCompactionEnabled = True
    storage.MaxCompactionExecTimePerSecondForZeroed = 100
    storage.SSDMaxBlobsPerUnit = 40960   # 5 blobs per range on avg
    storage.HDDMaxBlobsPerUnit = 327680  # 5 blobs per range on avg

    return storage


def storage_config_with_new_trims():
    storage = default_storage_config()
    storage.FlushThresholdSSD = 33554432  # 32 MiB
    storage.FlushThresholdHDD = 33554432  # 32 MiB
    storage.FreshByteCountHardLimitSSD = 1073741824  # 1 GiB
    storage.FreshByteCountHardLimitHDD = 1073741824  # 1 GiB
    storage.FreshByteCountThresholdForBackpressureSSD = 335544320  # 320 MiB
    storage.FreshByteCountThresholdForBackpressureHDD = 335544320  # 320 MiB
    storage.FreshByteCountLimitForBackpressureSSD = 536870912  # 512 MiB
    storage.FreshByteCountLimitForBackpressureHDD = 536870912  # 512 MiB
    storage.FreshBlobCountFlushThresholdSSD = 16384
    storage.FreshBlobCountFlushThresholdHDD = 16384
    storage.FreshBlobByteCountFlushThresholdSSD = 134217728  # 128 MiB
    storage.FreshBlobByteCountFlushThresholdHDD = 134217728  # 128 MiB
    storage.FreshSelectiveTrimEnabledSSD = True
    storage.FreshSelectiveTrimEnabledHDD = True
    storage.FreshDeadBlobByteCountTrimThresholdSSD = 524288  # 512 KiB
    storage.FreshDeadBlobByteCountTrimThresholdHDD = 524288  # 512 KiB

    return storage


def storage_config_with_new_features_and_new_trims():
    storage = storage_config_with_new_features_enabled()
    storage.MergeFrom(storage_config_with_new_trims())

    return storage


class TestCase(object):

    def __init__(
        self,
        name,
        config_path,
        storage_config_patches,
        features_config_patch,
        restart_interval=get_restart_interval(),
        check_disk_size=False,
        disk_id="",
        bs_failure_probability=None,
    ):
        self.name = name
        self.config_path = config_path
        self.storage_config_patches = storage_config_patches
        self.features_config_patch = features_config_patch
        self.restart_interval = restart_interval
        self.check_disk_size = check_disk_size
        self.disk_id = disk_id
        self.bs_failure_probability = bs_failure_probability


TESTS = [
    TestCase(
        "version1-two-partitions-and-checkpoints",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-two-partitions-and-checkpoints.txt",
        [
            storage_config_with_multiple_partitions(2),
            storage_config_with_multiple_partitions(1),
        ],
        None,
    ),
    TestCase(
        "version1-two-partitions-and-checkpoints-with-checkpoint-aware-cleanup",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-two-partitions-and-checkpoints.txt",
        [
            storage_config_with_checkpoint_aware_cleanup_enabled(2),
            default_storage_config(),
            storage_config_with_checkpoint_aware_cleanup_enabled(1),
        ],
        None,
    ),
    TestCase(
        "version1-incremental-compaction-and-patching",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        [
            storage_config_with_incremental_compaction_and_patching(),
            default_storage_config(),
        ],
        None,
    ),
    TestCase(
        "version1-incremental-compaction-and-patching-small-disk",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-small-disk.txt",
        [
            storage_config_with_incremental_compaction_and_patching(),
            default_storage_config(),
        ],
        None,
        restart_interval=None,
    ),
    TestCase(
        "version1-large-multipartition-disk",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-large-multipartition-disk.txt",
        [
            storage_config_with_multiple_partitions(16),
            storage_config_with_multiple_partitions(1),
        ],
        None,
    ),
    TestCase(
        "version1-largest-two-partition-disk",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-largest-two-partition-disk.txt",
        [
            default_storage_config_with_multipartition_volumes_feature(),
        ],
        None,
    ),
    TestCase(
        "version1-incremental-compaction-cloudid",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        None,
        features_config_with_incremental_compaction(),
    ),
    TestCase(
        "version1-fresh-channel-writes-enabled",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-fresh-channel-writes.txt",
        [
            storage_config_with_fresh_blocks_writer_enabled(False),
            storage_config_with_fresh_blocks_writer_enabled(True),
        ],
        None,
    ),
    TestCase(
        "version1-fresh-channel-writes-enabled-no-restarts",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-fresh-channel-writes.txt",
        [
            storage_config_with_fresh_blocks_writer_enabled(True),
        ],
        None,
        restart_interval=None,
    ),
    TestCase(
        "version1-mixed-index-cache",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-mixed-index-cache.txt",
        [
            storage_config_with_mixed_index_cache_enabled(),
        ],
        None,
    ),
    TestCase(
        "version1-adding-unconfirmed-blobs",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-adding-unconfirmed-blobs.txt",
        [
            storage_config_with_adding_unconfirmed_blobs_enabled(),
            default_storage_config(),
        ],
        None,
        bs_failure_probability=0.0001,
    ),
    TestCase(
        "version1-compaction-to-mixed-channel",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-compaction-to-mixed-channel.txt",
        [
            ordinary_prod_storage_config(),
            storage_config_with_compaction_merged_blob_threshold_hdd(),
            ordinary_prod_storage_config(),
        ],
        None,
    ),
    TestCase(
        "version1-read-block-mask-on-compaction-optimization-enabled",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        [
            storage_config_with_read_block_mask_on_compaction_optimization_enabled(
                False
            ),
            storage_config_with_read_block_mask_on_compaction_optimization_enabled(
                True
            ),
        ],
        None,
    ),
    TestCase(
        "version1-use-recreated-blob-metas-on-cleanup-enabled",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        [
            storage_config_with_use_recreated_blob_metas_on_cleanup_enabled(),
        ],
        None,
    ),
    TestCase(
        "version1-ignoring-zeroed-compaction",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-ignoring-zeroed-compaction.txt",
        [
            storage_config_with_ignoring_zeroed_compaction_enabled(),
        ],
        None,
    ),
    TestCase(
        "version1-mixed-blocks-filter",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        [
            storage_config_with_mixed_blocks_filter_enabled(),
        ],
        None,
    ),
    TestCase(
        "version1-with-new-features",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-multiple-ranges.txt",
        [
            storage_config_with_new_features_and_new_trims(),
        ],
        None,
    ),
    TestCase(
        "version1-blob-count-compaction-ssd",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-blob-count-compaction-ssd.txt",
        [storage_config_with_blob_count_compaction()],
        None,
    ),
    TestCase(
        "version1-blob-count-compaction-hdd-bs8k",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-blob-count-compaction-hdd-bs8k.txt",
        [storage_config_with_blob_count_compaction()],
        None,
    ),
    TestCase(
        "version1-8k-block-size-with-new-features",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-small-disk-bs8k.txt",
        [
            storage_config_with_new_features_enabled(),
        ],
        None,
        check_disk_size=True,
        disk_id="vol0",
    ),
    TestCase(
        "version1-8k-block-size-small-disk-with-new-trims",
        "cloud/blockstore/tests/loadtest/local-newfeatures/local-tablet-version-1-small-disk-bs8k.txt",
        [
            storage_config_with_new_features_and_new_trims(),
            storage_config_with_new_features_enabled(),
        ],
        None,
        check_disk_size=True,
        disk_id="vol0",
    ),
]


def _int_or_default(value, default=0):
    if value is None:
        return default
    return int(value)


def _channel_bytes_from_partition_info(partition_info):
    config = partition_info.get("Config", {})
    stats = partition_info.get("Stats", {})
    state = partition_info.get("State", {})

    block_size = _int_or_default(config.get("BlockSize"))
    blocks_count = _int_or_default(config.get("BlocksCount"))
    bytes_count = blocks_count * block_size

    mixed = _int_or_default(stats.get("MixedBlocksCount")) * block_size
    merged = _int_or_default(stats.get("MergedBlocksCount")) * block_size
    fresh_blocks = _int_or_default(state.get("FreshBlocksTotal"))
    if fresh_blocks == 0:
        fresh_blocks = _int_or_default(stats.get("FreshBlocksCount"))
    fresh = fresh_blocks * block_size

    return mixed, merged, fresh, bytes_count


def calculate_bytes_count_for_disk(client, disk_id, partition_count=1):
    mixed = 0
    merged = 0
    fresh = 0
    bytes_count = 0

    for partition_id in range(partition_count):
        partition_info = get_partition_info(client, disk_id, partition_id)

        part_mixed, part_merged, part_fresh, part_bytes_count = (
            _channel_bytes_from_partition_info(partition_info)
        )

        mixed += part_mixed
        merged += part_merged
        fresh += part_fresh
        bytes_count += part_bytes_count
    return mixed, merged, fresh, bytes_count


def check_channel_bytes_invariant(client, disk_id, partition_count=1):

    mixed, merged, fresh, bytes_count = calculate_bytes_count_for_disk(
        client, disk_id, partition_count
    )

    channel_bytes = mixed + merged + fresh
    assert channel_bytes < 2 * bytes_count, (
        "Disk {}: MixedBytesCount({}) + MergedBytesCount({}) + "
        "FreshBytesCount({}) = {} must be less than 2 * BytesCount({})".format(
            disk_id,
            mixed,
            merged,
            fresh,
            channel_bytes,
            bytes_count,
        )
    )


def get_partition_info(client, disk_id, partition_id=0):
    req = {"DiskId": disk_id, "PartitionId": partition_id}

    resp = client.execute_action("getpartitioninfo", req)

    return json.loads(resp)


def get_disk_blocks_count(client, disk_id, max_partitions=1):
    blocks_count = 0

    for partition_id in range(max_partitions):
        try:
            partition_info = get_partition_info(client, disk_id, partition_id)
        except AssertionError:
            if partition_id == 0:
                raise
            break

        blocks_count += int(partition_info.get("Config", {}).get("BlocksCount", 0))

    return blocks_count


def compact_range(client, disk_id, start_index, blocks_count):
    req = {
        "DiskId": disk_id,
        "StartIndex": str(start_index),
        "BlocksCount": blocks_count,
    }

    resp = client.execute_action("compactrange", req)

    return json.loads(resp)["OperationId"]


def get_compaction_status(client, disk_id, operation_id):
    req = {
        "DiskId": disk_id,
        "OperationId": operation_id,
    }

    resp = client.execute_action("getcompactionstatus", req)

    return json.loads(resp)


def wait_compaction(
    client, disk_id, operation_id, poll_interval_sec=1, timeout_sec=300
):
    deadline = time.time() + timeout_sec

    retry_count = 0

    while time.time() < deadline:
        retry_count += 1
        status = get_compaction_status(client, disk_id, operation_id)
        error = status.get("Error") or status.get("CompactionError")
        if error:
            raise AssertionError(
                f"Compaction of disk {disk_id} (operation {operation_id}) failed: {error}"
            )
        if status.get("IsCompleted"):
            return status
        time.sleep(poll_interval_sec)

    raise AssertionError(
        "Compaction of disk {} (operation {}) did not complete in {} seconds, retry count: {}".format(
            disk_id, operation_id, timeout_sec, retry_count
        )
    )


def compact_full_disk(client, disk_id):
    blocks_count = get_disk_blocks_count(client, disk_id)
    operation_id = compact_range(client, disk_id, 0, blocks_count)
    return wait_compaction(client, disk_id, operation_id)


def __run_test(test_case):
    endpoint_storage_dir = common.output_path() + "/endpoints-" + str(uuid.uuid4())
    nbd_socket_suffix = "_nbd"

    server = TServerAppConfig()
    server.ServerConfig.CopyFrom(TServerConfig())
    server.ServerConfig.ThreadsCount = thread_count()
    server.ServerConfig.StrictContractValidation = True
    server.ServerConfig.NbdEnabled = True
    server.ServerConfig.NbdSocketSuffix = nbd_socket_suffix
    server.ServerConfig.EndpointStorageType = EEndpointStorageType.ENDPOINT_STORAGE_FILE
    server.ServerConfig.EndpointStorageDir = endpoint_storage_dir
    server.KikimrServiceConfig.CopyFrom(TKikimrServiceConfig(PermanentActorCount=10))

    env = LocalLoadTest(
        "",
        server_app_config=server,
        storage_config_patches=test_case.storage_config_patches,
        use_in_memory_pdisks=True,
        features_config_patch=test_case.features_config_patch,
        restart_interval=test_case.restart_interval,
        bs_failure_probability=test_case.bs_failure_probability,
    )

    client = TClientConfig()
    client.NbdSocketSuffix = nbd_socket_suffix

    nbs_client = NbsClient(env.nbs_port)

    try:
        ret = run_test(
            test_case.name,
            test_case.config_path,
            env.nbs_port,
            env.mon_port,
            client_config=client,
            endpoint_storage_dir=endpoint_storage_dir,
            env_processes=[env.nbs],
        )

        if test_case.check_disk_size:
            compact_full_disk(nbs_client, test_case.disk_id)
            check_channel_bytes_invariant(nbs_client, test_case.disk_id)
    finally:
        if test_case.disk_id != "":
            nbs_client.destroy_volume(test_case.disk_id)
        env.tear_down()

    return ret


@pytest.mark.parametrize("test_case", TESTS, ids=[x.name for x in TESTS])
def test_load(test_case):
    config = common.get_param("config")
    if config is None:
        test_case.config_path = common.source_path(test_case.config_path)
        return __run_test(test_case)
