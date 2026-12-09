import subprocess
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
        # two guests mount the same directory, each over its own socket
        endpoints = ["guest0.sock", "guest1.sock"]
        mounts = [("shared", str(shared), str(root / endpoint)) for endpoint in endpoints]
        for iteration in range(2):
            server = VirtioFsServer(binary, mounts)
            try:
                server.start(common.output_path(), str(iteration))
                for endpoint in endpoints:
                    assert (root / endpoint).is_socket()
                    assert subprocess.check_output([
                        client, "read", "--filesystem", endpoint, "--path", "/keep",
                        "--server-port", str(server.local_port),
                    ], timeout=30) == b"shared contents"
                other = root / "other"
                other.mkdir(exist_ok=True)
                other_mounts = [(tag, str(other), socket) for tag, _, socket in mounts]
                with pytest.raises(ValueError, match="another shared directory"):
                    VirtioFsServer(binary, other_mounts).start(common.output_path(), "other")
                assert server.daemon.is_alive()
            finally:
                server.stop()
            assert not server.daemon.is_alive()
            assert (shared / "keep").read_text() == "shared contents"


def test_start_failure_stops_daemon():
    binary = get_virtiofs_server_binary()
    with tempfile.TemporaryDirectory(prefix="local-vfs-") as temp:
        server = VirtioFsServer(binary, [("shared", temp, str(Path(temp) / "vhost.sock"))])

        def fail(*args):
            raise RuntimeError("startup failed")

        server._run_client = fail
        with pytest.raises(RuntimeError, match="startup failed"):
            server.start(common.output_path(), "failure")
        assert not server.daemon.is_alive()
