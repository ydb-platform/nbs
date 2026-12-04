import tempfile
from pathlib import Path

import pytest
import yatest.common as common

from cloud.storage.core.tools.testing.virtiofs_server.lib import (
    VirtioFsServer,
    get_virtiofs_client_binary,
    get_virtiofs_server_binary,
)


def test_local_vhost_restart():
    binary = get_virtiofs_server_binary()
    client = get_virtiofs_client_binary()
    with tempfile.TemporaryDirectory(prefix="local-vfs-") as temp:
        root = Path(temp)
        shared = root / 'shared "directory'
        shared.mkdir()
        (shared / "keep").write_text("shared contents")
        endpoint = str(root / "vhost.sock")
        for iteration in range(2):
            server = VirtioFsServer(binary, endpoint, str(shared))
            try:
                server.start(common.output_path(), str(iteration))
                server.wait_for_socket()
                result = common.execute(
                    [
                        client, "read", "--filesystem", "shared", "--path", "/keep",
                        "--server-port", str(server.local_port), "--verbose", "trace",
                    ],
                    stderr=common.output_path(f"filestore-read-{iteration}.err"),
                    timeout=30,
                )
                assert result.stdout == b"shared contents"
                other = root / "other"
                other.mkdir(exist_ok=True)
                with pytest.raises(ValueError, match="another shared directory"):
                    VirtioFsServer(binary, endpoint, str(other)).start(common.output_path(), "other")
                assert server.daemon.is_alive()
            finally:
                server.stop()
            assert not server.daemon.is_alive()
            assert (shared / "keep").read_text() == "shared contents"


def test_start_failure_stops_daemon():
    binary = get_virtiofs_server_binary()
    with tempfile.TemporaryDirectory(prefix="local-vfs-") as temp:
        server = VirtioFsServer(binary, str(Path(temp) / "vhost.sock"), temp)

        def fail(*args):
            raise RuntimeError("startup failed")

        server._run_client = fail
        with pytest.raises(RuntimeError, match="startup failed"):
            server.start(common.output_path(), "failure")
        assert not server.daemon.is_alive()
