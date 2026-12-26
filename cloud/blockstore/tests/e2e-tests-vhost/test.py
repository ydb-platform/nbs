import json
import logging
import subprocess
import tempfile

from pathlib import Path

import pytest
import yatest.common as common

import contrib.ydb.tests.library.common.yatest_common as yatest_common
from contrib.ydb.core.protos.flat_tx_scheme_pb2 import StatusPathDoesNotExist
from cloud.blockstore.config.cells_pb2 import TCellsConfig
from cloud.blockstore.config.storage_pb2 import TStorageServiceConfig
from cloud.blockstore.config.server_pb2 import TServerAppConfig, TKikimrServiceConfig
from cloud.blockstore.config.client_pb2 import TClientConfig, TClientAppConfig
from cloud.blockstore.public.api.protos.volume_pb2 import TDescribeVolumeResponse, TStatVolumeResponse
from cloud.blockstore.public.sdk.python.client.error_codes import EResult, make_scheme_shard_error
from cloud.blockstore.tests.python.lib.loadtest_env import LocalLoadTest
from cloud.blockstore.tests.python.lib.test_base import (
    thread_count,
    wait_for_nbs_server,
)
from cloud.storage.core.protos.endpoints_pb2 import (
    EEndpointStorageType,
)

from google.protobuf.text_format import MessageToString, Parse


BLOCKSTORE_CLIENT_PATH = common.binary_path(
    "cloud/blockstore/apps/client/blockstore-client")


def init(stored_endpoints_path=None, cells_config=None, storage_config_patches=None):
    # We run inside qemu, so do not need to cleanup
    temp_dir = tempfile.TemporaryDirectory(dir="/tmp")
    logging.info("Created temporary dir %s", temp_dir.name)
    sockets_dir = Path(temp_dir.name)
    server = TServerAppConfig()
    server.ServerConfig.NbdEnabled = False
    server.ServerConfig.UnixSocketPath = str(sockets_dir / "grpc.sock")
    server.ServerConfig.VhostEnabled = True
    server.ServerConfig.NbdEnabled = False
    server.ServerConfig.VhostDiscardEnabled = True
    server.ServerConfig.VhostOptimalIoSize = 4 * 1024 * 1024
    server.ServerConfig.ThreadsCount = thread_count()
    server.ServerConfig.StrictContractValidation = True
    endpoints_dir = Path(common.output_path()) / f"endpoints-{hash(common.context.test_name)}"
    endpoints_dir.mkdir(exist_ok=True)
    server.ServerConfig.EndpointStorageType = EEndpointStorageType.ENDPOINT_STORAGE_FILE
    server.ServerConfig.EndpointStorageDir = str(endpoints_dir)
    server.ServerConfig.AllowAllRequestsViaUDS = True
    server.KikimrServiceConfig.CopyFrom(TKikimrServiceConfig())
    if stored_endpoints_path:
        stored_endpoints_path.mkdir(exist_ok=True)
    env = LocalLoadTest(
        endpoint="",
        server_app_config=server,
        cells_config=cells_config,
        storage_config_patches=storage_config_patches,
        use_in_memory_pdisks=True)

    # Keep the control socket directory alive across nbs.restart().
    env.sockets_dir = temp_dir

    client_config_path = Path(yatest_common.output_path()) / "client-config.txt"
    client_config = TClientAppConfig()
    client_config.ClientConfig.CopyFrom(TClientConfig())
    client_config.ClientConfig.Host = "localhost"
    client_config.ClientConfig.InsecurePort = env.nbs_port
    client_config_path.write_text(MessageToString(client_config))

    def run(*args, **kwargs):
        args = [BLOCKSTORE_CLIENT_PATH,
                *args,
                "--config",
                str(client_config_path)]
        script_input = kwargs.get("input")
        if script_input is not None:
            script_input = script_input + "\n"

        logging.info("running command: %s" % args)
        result = subprocess.run(
            args,
            cwd=kwargs.get("cwd"),
            check=False,
            capture_output=True,
            input=script_input,
            timeout=kwargs.get("timeout"),
            text=True,
        )

        logging.info("Stdout: %s", result.stdout)
        logging.info("Stderr: %s", result.stderr)
        return result

    return env, run


def cleanup_after_test(env: LocalLoadTest):
    if env is None:
        return
    env.tear_down()


def log_called_process_error(exc):
    logging.error(
        "Failed %s, stdout: %s, stderr: %s",
        str(exc.args),
        exc.stderr,
        exc.stdout,
        exc_info=exc,
    )


def test_start_vhost_endpoint():
    env, run = init()

    volume_name = "example-disk"
    block_size = 4096
    blocks_count = 1024
    socket_path = "/tmp/vhost.sock"

    try:
        result = run(
            "createvolume",
            "--disk-id",
            volume_name,
            "--blocks-count",
            str(blocks_count),
            "--block-size",
            str(block_size),
        )
        assert result.returncode == 0

        result = run(
            "startendpoint",
            "--disk-id",
            volume_name,
            "--socket",
            socket_path,
            "--ipc-type",
            "vhost",
        )
        assert result.returncode == 0

    except subprocess.CalledProcessError as e:
        log_called_process_error(e)
        raise

    finally:
        run(
            "stopendpoint",
            "--socket",
            socket_path,
        )

        result = run(
            "destroyvolume",
            "--disk-id",
            volume_name,
            input=volume_name,
        )

        cleanup_after_test(env)


@pytest.fixture
def peer_cell_port(tmp_path):
    # The peer needs its own YDB and NBS configs so that it has an independent volume catalog.
    peer = LocalLoadTest(
        endpoint="",
        cells_config=TCellsConfig(CellsEnabled=True, CellId="peer"),
        use_in_memory_pdisks=True,
        output_path=str(tmp_path / "peer"),
    )
    try:
        yield peer.nbs_port
    finally:
        peer.tear_down()


def test_restore_vhost_during_reverse_copy(peer_cell_port):
    cells = TCellsConfig(CellsEnabled=True, CellId="local-cell")
    cells.Cells.add(CellId="peer", GrpcPort=peer_cell_port).Hosts.add(Fqdn="localhost")

    # Limit the copy rate so that the link stays in Preparing across restart.
    storage = TStorageServiceConfig()
    storage.LinkedDiskFillBandwidth.add(
        ReadBandwidth=1, WriteBandwidth=1, ReadIoDepth=1, WriteIoDepth=1)
    env, run = init(cells_config=cells, storage_config_patches=[storage])

    def cli(*args, request=None):
        result = run(*args, "--verbose", "error", timeout=60, input=request)
        assert result.returncode == 0, (result.stdout, result.stderr)
        return result.stdout

    def link_status():
        link = {"LeaderDiskId": "disk-copy", "FollowerDiskId": "disk"}
        output = cli(
            "executeaction", "--action", "getlinkstatus",
            "--input-bytes", json.dumps(link),
        )
        return json.loads(output)["Status"]

    def active_clients(disk_id):
        stats = Parse(cli("statvolume", "--disk-id", disk_id), TStatVolumeResponse())
        return {client.ClientId for client in stats.Clients if not client.DisconnectTimestamp}

    socket_path = str(Path(env.sockets_dir.name) / "reverse-copy.sock")
    try:
        # Persist the logical name while only the physical source exists.
        geometry = [
            "--blocks-count", "65536", "--block-size", "4096", "--storage-media-kind", "ssd",
        ]
        cli("createvolume", "--disk-id", "disk-copy", *geometry)
        cli(
            "startendpoint", "--disk-id", "disk", "--socket", socket_path,
            "--ipc-type", "vhost", "--client-id", "copy-client", "--persistent",
        )

        # The follower now occupies the logical name requested at startup.
        cli(
            "createvolume", "--disk-id", "disk", *geometry,
            "--tags", "source-disk-id=disk-copy",
        )
        cli(
            "createvolumelink", "--leader-disk-id", "disk-copy",
            "--follower-disk-id", "disk",
        )

        # An unreachable peer would cause retries instead of a definitive "not found".
        output = cli(
            "describevolume", "--port", str(peer_cell_port), "--proto",
            request='Headers { CellId: "peer" } DiskId: "disk"',
        )
        error = Parse(output, TDescribeVolumeResponse()).Error
        assert error.Code in (
            EResult.E_NOT_FOUND.value,
            make_scheme_shard_error(StatusPathDoesNotExist),
        ), error

        # Restart only the server that owns the endpoint, while the copy is in progress.
        assert link_status() == "LINK_STATUS_PREPARING"
        env.nbs.restart()
        wait_for_nbs_server(env.nbs_port)

        # A stale socket can survive a failed restore. Check the active
        # endpoint and the physical volume to which its client was mounted.
        endpoints = cli("listendpoints", "--wait-for-restoring")
        assert link_status() == "LINK_STATUS_PREPARING"
        assert socket_path in endpoints
        assert "copy-client" in active_clients("disk-copy")
        assert "copy-client" not in active_clients("disk")
    finally:
        cleanup_after_test(env)
