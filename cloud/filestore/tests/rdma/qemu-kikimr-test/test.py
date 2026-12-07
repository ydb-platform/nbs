import json
import logging
import os
import re
import shlex
import time

from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
import yatest.common as common

import cloud.storage.core.tools.testing.fio.lib as fio

from cloud.filestore.tests.python.lib.client import FilestoreCliClient
from cloud.storage.core.tools.testing.qemu.lib.common import (
    SshToGuest,
    env_with_guest_index,
)

logger = logging.getLogger(__name__)

# RDMA is disabled in nfs-rdma.txt and nfs-storage-patch.txt until soft-RoCE
# is set up in CI. The tests do not fail if the requests do not go over RDMA:
# they write to the log whether the connection is established and how many
# requests went over it.

FIO_TIMEOUT = 180
COUNTERS_TIMEOUT = 30
# fio runs for 15 seconds
TABLET_RESTART_DELAY = 7

# The requests of these sizes reach the tablet in different ways:
# 128 B and 4 KiB - WriteData that fits an eager request, ReadData;
# 32 KiB - WriteData that is larger than an eager request, ReadData;
# 1 MiB - three-stage write: GenerateBlobIds and AddData, two-stage read:
# DescribeData.
TESTS = fio.generate_tests(
    duration=15,
    scenarios=["randrw"],
    sizes=[128, 4 * fio.KB, 32 * fio.KB, 1 * fio.MB],
    iodepths=[16])

# the tablet requests that the service sends over RDMA
RDMA_REQUESTS = [
    "WriteData",
    "GenerateBlobIds",
    "AddData",
    "ReadData",
    "DescribeData",
]

RDMA_CLIENT_COUNTERS = [
    "CompletedRdmaRequests",
    "AbortedRdmaRequests",
    "RdmaErrors",
]

# the negotiated sizes of an eager request, of an eager response and of the
# inline data
CONNECTED = (
    r"connected \(eager (\d+)B, eager response (\d+)B, max inline data (\d+)B")
ACCEPTED = (
    r"accept \S+ \(eager (\d+)B, eager response (\d+)B, "
    r"max inline data (\d+)B\)")


def get_sensors(mon_port, component):
    url = "http://localhost:{}/counters/counters=filestore/component={}/json".format(
        mon_port,
        component)
    response = requests.get(url, timeout=10)
    # there is no component of the RDMA client if the client is not started
    if response.status_code in [
        requests.codes.not_found,
        requests.codes.no_content,
    ]:
        return []
    response.raise_for_status()
    return response.json().get("sensors", [])


def get_counters():
    mon_port = os.getenv("NFS_VHOST_MON_PORT")

    rdma = {
        s["labels"]["sensor"]: s["value"]
        for s in get_sensors(mon_port, "rdma_client")
    }

    # a request that the tablet has failed is counted in "Errors" only
    counters = {}
    for s in get_sensors(mon_port, "service"):
        labels = s["labels"]
        if labels.get("sensor") in ["Count", "Errors"] and len(labels) == 2:
            request = labels["request"]
            counters[request] = counters.get(request, 0) + s["value"]

    counters["CompletedRdmaRequests"] = rdma.get("CompletedRequests", 0)
    counters["AbortedRdmaRequests"] = rdma.get("AbortedRequests", 0)
    counters["RdmaErrors"] = rdma.get("Errors", 0)
    return counters


def get_counters_diff(before, timeout):
    deadline = time.monotonic() + timeout
    while True:
        after = get_counters()
        counters = {
            key: after[key] - before.get(key, 0)
            for key in after
            if after[key] != before.get(key, 0)
        }
        for key in RDMA_REQUESTS + RDMA_CLIENT_COUNTERS:
            counters.setdefault(key, 0)

        if (all_reads_and_writes_went_over_rdma(counters)
                or time.monotonic() > deadline):
            return counters
        time.sleep(1)


# A write is one WriteData request to the tablet or GenerateBlobIds + AddData,
# a read is one ReadData or DescribeData request. The other requests go
# through the pipe.
def all_reads_and_writes_went_over_rdma(counters):
    return (
        counters["CompletedRdmaRequests"] ==
        counters["WriteData"] + counters["AddData"] + counters["ReadData"])


def log_rdma_requests(name, counters):
    logger.info(
        "%s: all reads and writes went over RDMA: %s, requests: %s",
        name,
        all_reads_and_writes_went_over_rdma(counters),
        {key: counters[key] for key in RDMA_REQUESTS + RDMA_CLIENT_COUNTERS})


def read_daemon_log(name):
    with open(common.output_path(name)) as f:
        return f.read()


def is_rdma_connected():
    return re.search(CONNECTED, read_daemon_log("filestore-vhost.err")) is not None


# the counters of the requests that go through the pipe are not waited for
def get_counters_timeout():
    return COUNTERS_TIMEOUT if is_rdma_connected() else 0


def run_fio(test, file_name):
    ssh = SshToGuest(
        user="qemu",
        port=int(os.getenv(env_with_guest_index("QEMU_FORWARDING_PORT", 0))),
        key=os.getenv("QEMU_SSH_KEY"))

    fio_bin = common.build_path("cloud/storage/core/tools/testing/fio/bin/fio")
    command = "sudo truncate -s {} {} && sudo {}".format(
        test.size,
        shlex.quote(file_name),
        shlex.join(test.get_fio_cmd(fio_bin, file_name)))

    result = common.execute(ssh.get_command(command, timeout=FIO_TIMEOUT))
    return json.loads(result.stdout)


def test_connection():
    # the endpoint is started when the session is created
    connected = re.findall(CONNECTED, read_daemon_log("filestore-vhost.err"))
    accepted = re.findall(ACCEPTED, read_daemon_log("filestore-server.err"))

    logger.info(
        "RDMA connection is %s: vhost connected %s, server accepted %s",
        "established" if connected and accepted else "not established",
        connected,
        accepted)


@pytest.mark.parametrize("name", TESTS.keys())
def test_fio(name):
    test = TESTS[name]
    file_name = "{}/{}.dat".format(os.getenv("NFS_MOUNT_PATH"), name)

    before = get_counters()

    results = run_fio(test, file_name)
    assert sum(int(job["error"]) for job in results["jobs"]) == 0

    counters = get_counters_diff(before, get_counters_timeout())
    log_rdma_requests(name, counters)

    assert counters["WriteData"] > 0, counters
    assert counters["ReadData"] > 0, counters


def test_tablet_restart():
    test = next(t for t in TESTS.values() if t.request_size == 4 * fio.KB)
    file_name = "{}/{}.dat".format(os.getenv("NFS_MOUNT_PATH"), test.name)

    client = FilestoreCliClient(
        common.binary_path("cloud/filestore/apps/client/filestore-client"),
        os.getenv("NFS_SERVER_PORT"),
        cwd=common.output_path())

    before = get_counters()

    with ThreadPoolExecutor(max_workers=1) as executor:
        fio_results = executor.submit(run_fio, test, file_name)
        time.sleep(TABLET_RESTART_DELAY)
        client.execute_action(
            "restarttablet",
            {"FileSystemId": os.getenv("NFS_FILESYSTEM")})
        results = fio_results.result()

    assert sum(int(job["error"]) for job in results["jobs"]) == 0

    counters = get_counters_diff(before, 0)
    log_rdma_requests("tablet restart", counters)

    assert counters["WriteData"] > 0, counters
    assert counters["ReadData"] > 0, counters

    before = get_counters()

    results = run_fio(test, file_name)
    assert sum(int(job["error"]) for job in results["jobs"]) == 0

    counters = get_counters_diff(before, get_counters_timeout())
    log_rdma_requests("after tablet restart", counters)

    assert counters["WriteData"] > 0, counters
    assert counters["ReadData"] > 0, counters
