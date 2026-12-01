import logging
import os
import shlex

import yatest.common as common

from cloud.storage.core.tools.testing.qemu.lib.common import SshToGuest

BINARY = "cloud/filestore/tools/testing/stale_node_attr_loop/stale-node-attr-loop"
MAX_RUNTIME_SECONDS = 60
TIMEOUT_SECONDS = MAX_RUNTIME_SECONDS + 120


def test_node_attributes_after_unconfirmed_writes():
    ssh = SshToGuest(
        user="qemu",
        port=int(os.environ["QEMU_FORWARDING_PORT"]),
        key=os.environ["QEMU_SSH_KEY"])
    path = os.path.join(os.environ["NFS_MOUNT_PATH"], "stale_node_attr_loop.txt")
    cmd = f"{shlex.quote(common.binary_path(BINARY))}" \
        f" {shlex.quote(path)} {MAX_RUNTIME_SECONDS}"
    result = common.execute(
        ssh.get_command(cmd, timeout=TIMEOUT_SECONDS),
        check_exit_code=False,
        timeout=TIMEOUT_SECONDS + 10)
    out = result.stdout.decode("utf8", errors="replace")
    err = result.stderr.decode("utf8", errors="replace")
    logging.info("stdout:\n%s\nstderr:\n%s", out, err)

    assert result.exit_code == 0, f"test failed with exit code={result.exit_code}"
