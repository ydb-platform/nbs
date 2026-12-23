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

# The requests that the service sends to the tablet over RDMA, one tablet
# request each. A write is one WriteData request to the tablet or
# GenerateBlobIds + AddData, a read is one ReadData or DescribeData request.
RDMA_REQUESTS = [
    "WriteData",
    "AddData",
    "ReadData",
    "GetNodeAttr",
    "SetNodeAttr",
    "GetNodeXAttr",
    "SetNodeXAttr",
    "ListNodeXAttr",
    "RemoveNodeXAttr",
    "CreateNode",
    "UnlinkNode",
    "RenameNode",
    "AccessNode",
    "ReadLink",
    "CreateHandle",
    "DestroyHandle",
    "AllocateData",
    "AcquireLock",
    "ReleaseLock",
    "TestLock",
    "ResetSession",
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

        if (all_requests_went_over_rdma(counters)
                or time.monotonic() > deadline):
            return counters
        time.sleep(1)


# The other requests, ListNodes and StatFileStore, go through the pipe.
def all_requests_went_over_rdma(counters):
    return (
        counters["CompletedRdmaRequests"] ==
        sum(counters[request] for request in RDMA_REQUESTS))


def log_rdma_requests(name, counters):
    logger.info(
        "%s: all requests went over RDMA: %s, requests: %s",
        name,
        all_requests_went_over_rdma(counters),
        {key: value for key, value in sorted(counters.items()) if value})


def read_daemon_log(name):
    with open(common.output_path(name)) as f:
        return f.read()


def is_rdma_connected():
    return re.search(CONNECTED, read_daemon_log("filestore-vhost.err")) is not None


# the counters of the requests that go through the pipe are not waited for
def get_counters_timeout():
    return COUNTERS_TIMEOUT if is_rdma_connected() else 0


def execute_in_guest(command):
    ssh = SshToGuest(
        user="qemu",
        port=int(os.getenv(env_with_guest_index("QEMU_FORWARDING_PORT", 0))),
        key=os.getenv("QEMU_SSH_KEY"))

    return common.execute(ssh.get_command(command, timeout=FIO_TIMEOUT))


def run_fio(test, file_name):
    fio_bin = common.build_path("cloud/storage/core/tools/testing/fio/bin/fio")
    command = "sudo truncate -s {} {} && sudo {}".format(
        test.size,
        shlex.quote(file_name),
        shlex.join(test.get_fio_cmd(fio_bin, file_name)))

    return json.loads(execute_in_guest(command).stdout)


def test_connection():
    # the endpoint is started when the session is created
    connected = re.findall(CONNECTED, read_daemon_log("filestore-vhost.err"))
    accepted = re.findall(ACCEPTED, read_daemon_log("filestore-server.err"))

    logger.info(
        "RDMA connection is %s: vhost connected %s, server accepted %s",
        "established" if connected and accepted else "not established",
        connected,
        accepted)

    assert connected
    assert accepted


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
    assert all_requests_went_over_rdma(counters), counters


def test_metadata():
    directory = shlex.quote("{}/metadata".format(os.getenv("NFS_MOUNT_PATH")))

    before = get_counters()

    execute_in_guest(" && ".join([
        "sudo mkdir {0}",
        "sudo touch {0}/file",
        "sudo ln {0}/file {0}/link",
        "sudo ln -s file {0}/symlink",
        "sudo readlink {0}/symlink",
        "sudo chmod 600 {0}/file",
        "sudo mv {0}/file {0}/renamed",
        "sudo stat {0}/renamed",
        "sudo ls -l {0}",
        "sudo rm -r {0}",
    ]).format(directory))

    counters = get_counters_diff(before, get_counters_timeout())
    log_rdma_requests("metadata", counters)

    for request in [
        "CreateNode",
        "GetNodeAttr",
        "SetNodeAttr",
        "ReadLink",
        "RenameNode",
        "UnlinkNode",
    ]:
        assert counters[request] > 0, counters
    assert counters.get("ListNodes", 0) > 0, counters
    assert all_requests_went_over_rdma(counters), counters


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
    assert all_requests_went_over_rdma(counters), counters
