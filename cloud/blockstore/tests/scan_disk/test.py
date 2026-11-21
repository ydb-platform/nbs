import collections
import json
import os
import subprocess
import time

import pytest

import cloud.blockstore.public.sdk.python.protos as protos
import cloud.blockstore.tests.python.lib.daemon as daemon
import yatest.common as yatest_common

from cloud.blockstore.public.sdk.python.client import ClientError, Session
from cloud.blockstore.tests.python.lib.config import NbsConfigurator
from cloud.blockstore.tests.python.lib.test_client import CreateTestClient

from library.python.retry import retry


CLIENT_PATH = yatest_common.binary_path(
    "cloud/blockstore/apps/client/blockstore-client")

BLOCK_SIZE = 4096
# SSD writes of at least 128 KiB go to merged blobs, one blob per write.
BLOCKS_PER_BLOB = 32
BLOBS_PER_RANGE = 1024 // BLOCKS_PER_BLOB
CLIENT_TIMEOUT_SEC = 300
SCAN_TIMEOUT_SEC = 300
RETRY_INTERVAL_SEC = 0.5
# Enough batches of one blob that a restart lands in the middle of the scan.
RESTART_BLOB_COUNT = 1000


@pytest.fixture(name='ydb')
def start_ydb_cluster():
    ydb_cluster = daemon.start_ydb()
    yield ydb_cluster
    ydb_cluster.stop()


def make_nbs_config(ydb, checksums=False):
    cfg = NbsConfigurator(ydb)
    cfg.generate_default_nbs_configs()
    if checksums:
        cfg.files["storage"].DiskPrefixLengthWithBlockChecksumsInBlobs = \
            1024 ** 3
    return cfg


@pytest.fixture(name='nbs_config')
def create_nbs_config(request, ydb):
    return make_nbs_config(ydb, checksums=getattr(request, 'param', False))


@pytest.fixture(name='nbs')
def start_nbs_daemon(nbs_config):
    nbs = daemon.start_nbs(nbs_config)
    yield nbs
    nbs.kill()


@pytest.fixture(name='client')
def create_client(nbs):
    return CreateTestClient(f"localhost:{nbs.port}")


@retry(max_times=10, exception=ClientError)
def create_volume(client, disk_id, blocks_count):
    client.create_volume(
        disk_id=disk_id,
        block_size=BLOCK_SIZE,
        blocks_count=blocks_count,
        storage_media_kind=protos.STORAGE_MEDIA_SSD)


def write_blobs(client, disk_id, blob_count, overwritten_blob_count=0):
    session = Session(client, disk_id, "")
    session.mount_volume()

    def write_blob(blob_index, fill):
        session.write_blocks(
            blob_index * BLOCKS_PER_BLOB,
            [bytes([fill]) * BLOCK_SIZE] * BLOCKS_PER_BLOB)

    for i in range(blob_count):
        write_blob(i, 1)
    # Each overwrite leaves one dead blob behind.
    for i in range(overwritten_blob_count):
        write_blob(i, 2)

    session.unmount_volume()


def make_volume(client, disk_id, blob_count, overwritten_blob_count=0):
    range_count = (blob_count + BLOBS_PER_RANGE - 1) // BLOBS_PER_RANGE
    create_volume(client, disk_id, range_count * 1024)
    write_blobs(client, disk_id, blob_count, overwritten_blob_count)


def execute_action(nbs, action, action_input):
    command = [
        CLIENT_PATH, "executeaction",
        "--action", action,
        "--input-bytes", json.dumps(action_input),
        "--host", "localhost",
        "--port", str(nbs.port),
    ]
    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=CLIENT_TIMEOUT_SEC)
    return result.returncode, result.stdout


def save_response(responses_file, response):
    responses_file.write(json.dumps(response) + "\n")
    responses_file.flush()
    os.fsync(responses_file.fileno())


def make_next_batch_fields(response):
    return {
        "Cursor": response.get("NextCursor", ""),
        "MaxCommitId": response["ScanCommitId"],
    }


class TPartitionScan:
    """Scans one partition the way a sweep script does: saves every batch
    response, sends the next batch from the last saved one, and sends a failed
    batch again."""

    def __init__(self, nbs, disk_id, responses_path, **fields):
        self.nbs = nbs
        self.scan_input = {"DiskId": disk_id, "PartitionIndex": 0, **fields}
        self.responses_path = responses_path
        self.responses = []
        self.failed_batches = 0

    def is_done(self):
        return bool(self.responses) and self.responses[-1].get("IsCompleted")

    def run(self, on_batch=lambda responses: None):
        deadline = time.monotonic() + SCAN_TIMEOUT_SEC
        with open(self.responses_path, "a") as responses_file:
            while not self.is_done():
                assert time.monotonic() < deadline, \
                    "the scan didn't finish in time"
                self._scan_batch(responses_file, on_batch)
        return self.responses

    def _scan_batch(self, responses_file, on_batch):
        scan_input = dict(self.scan_input)
        if self.responses:
            scan_input.update(make_next_batch_fields(self.responses[-1]))

        returncode, output = execute_action(self.nbs, "scandisk", scan_input)
        if returncode != 0:
            self.failed_batches += 1
            time.sleep(RETRY_INTERVAL_SEC)
            return

        response = json.loads(output)
        save_response(responses_file, response)
        self.responses.append(response)
        on_batch(self.responses)


def scan_partition(nbs, disk_id, name, on_batch=lambda responses: None, **fields):
    responses_path = yatest_common.output_path(f"scan-{name}.jsonl")
    scan = TPartitionScan(nbs, disk_id, responses_path, **fields)
    responses = scan.run(on_batch)

    # The saved file alone is enough to resume from.
    with open(responses_path) as f:
        assert [json.loads(line) for line in f] == responses

    return scan, responses


def sum_blob_counts(responses):
    total = collections.Counter()
    for response in responses:
        for name, value in response.get("BlobCounts", {}).items():
            total[name] += int(value)
    return total


def check_full_counts(responses, live_blob_count, dead_blob_count):
    assert responses[-1].get("IsCompleted"), responses[-1]
    for response in responses:
        assert response.get("BlobResults", []) == [], response

    total = sum_blob_counts(responses)
    assert total["CheckedBlobs"] == live_blob_count
    assert total["DeadBlobs"] == dead_blob_count
    assert total["BrokenBlobs"] == 0
    assert total["UncheckedBlobs"] == 0
    assert total["DeletedDuringScan"] == 0
    return total


def get_partition_tablet_id(client, disk_id):
    output = client.execute_DescribeVolume(DiskId=disk_id)
    return json.loads(output)["Partitions"][0]["TabletId"]


# Calls restart once, after the first saved batch that doesn't end the scan.
def make_restart_after_first_batch(restart):
    restarted = []

    def on_batch(responses):
        if not restarted and not responses[-1].get("IsCompleted"):
            restarted.append(True)
            restart()

    return on_batch, restarted


def test_scan_disk(client, nbs):
    make_volume(client, "vol0", blob_count=10, overwritten_blob_count=3)

    # blockstore-client passes the input to the server as it is.
    scan, responses = scan_partition(
        nbs, "vol0", "full", BatchSize=4, BatchDeadlineMs=60000)

    total = check_full_counts(
        responses,
        live_blob_count=10,
        dead_blob_count=3)
    assert scan.failed_batches == 0
    # The disk has no block checksums, so nothing is read.
    assert total["ReadBlobs"] == 0
    assert len(responses) >= 3
    for response in responses:
        assert int(response["ScanCommitId"]) > 0


def test_scan_disk_resumes_after_tablet_restart(client, nbs):
    make_volume(client, "vol0", RESTART_BLOB_COUNT)
    tablet_id = get_partition_tablet_id(client, "vol0")

    on_batch, restarted = make_restart_after_first_batch(
        lambda: client.execute_KillTablet(TabletId=tablet_id))
    _, responses = scan_partition(
        nbs, "vol0", "tablet-restart", on_batch, BatchSize=1, MaxInFlight=1)

    assert restarted, "the scan finished in one batch"
    check_full_counts(
        responses,
        live_blob_count=RESTART_BLOB_COUNT,
        dead_blob_count=0)


def test_scan_disk_survives_nbs_restart(client, nbs):
    make_volume(client, "vol0", RESTART_BLOB_COUNT)

    def restart_nbs():
        nbs.kill()
        nbs.start()

    on_batch, restarted = make_restart_after_first_batch(restart_nbs)
    _, responses = scan_partition(
        nbs, "vol0", "nbs-restart", on_batch, BatchSize=1, MaxInFlight=1)

    assert restarted, "the scan finished in one batch"
    check_full_counts(
        responses,
        live_blob_count=RESTART_BLOB_COUNT,
        dead_blob_count=0)


@pytest.mark.parametrize('nbs_config', [True], indirect=True, ids=['checksums'])
def test_scan_disk_verifies_checksums(client, nbs):
    blob_count = 10
    make_volume(client, "vol0", blob_count, overwritten_blob_count=2)

    scan, responses = scan_partition(nbs, "vol0", "checksums")

    total = check_full_counts(
        responses,
        live_blob_count=blob_count,
        dead_blob_count=2)
    assert scan.failed_batches == 0
    assert total["ReadBlobs"] == blob_count
    assert total["ChecksumVerifiedBlobs"] == blob_count
    assert total["ChecksumMismatchBlobs"] == 0
    assert total["ReadFailedBlobs"] == 0
    assert total["NotReadBlobs"] == 0


def test_scan_disk_reads_all_blobs(client, nbs):
    blob_count = 10
    make_volume(client, "vol0", blob_count, overwritten_blob_count=2)

    scan, responses = scan_partition(
        nbs, "vol0", "read-all", ReadAllBlobs=True)

    total = check_full_counts(
        responses,
        live_blob_count=blob_count,
        dead_blob_count=2)
    assert scan.failed_batches == 0
    assert total["ReadBlobs"] == blob_count
    assert total["ChecksumVerifiedBlobs"] == 0
    assert total["ReadFailedBlobs"] == 0
    assert total["NotReadBlobs"] == 0
