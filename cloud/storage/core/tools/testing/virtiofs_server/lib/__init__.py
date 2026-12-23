import errno
import hashlib
import json
import logging
import os
import signal
import stat
import subprocess
import time
from pathlib import Path

import yatest.common as common
from yatest.common.network import PortManager

from contrib.ydb.tests.library.harness.daemon import Daemon

logger = logging.getLogger(__name__)


def get_virtiofs_server_binary():
    return common.binary_path(
        "cloud/storage/core/tools/testing/virtiofs_server/filestore-bin/filestore-vhost")


def get_virtiofs_client_binary():
    return common.binary_path(
        "cloud/storage/core/tools/testing/virtiofs_server/filestore-bin/filestore-client")


def daemon_log_files(prefix, cwd):
    files = [
        ("stdout_file", ".out"),
        ("stderr_file", ".err"),
    ]

    ret = {}
    for tag, suffix in files:
        name = os.path.abspath(os.path.join(cwd, prefix + suffix))
        with open(name, mode='w'):
            pass

        ret[tag] = name

    return ret


class VirtioFsServer:
    def __init__(self, virtiofs_server_binary, mount_paths):
        self.virtiofs_server_binary = virtiofs_server_binary
        self.mount_paths = mount_paths

    @property
    def daemon(self):
        return self.virtiofs_server

    @property
    def pid(self):
        return self.daemon.daemon.process.pid

    def start(self, output_path, tag):
        self.tag = tag
        # Keep the export symlinks out of collected test artifacts; reuse state
        # when restarting the same sockets during migration.
        sockets = sorted(os.path.abspath(socket_path) for _, _, socket_path in self.mount_paths)
        statePath = Path(common.work_path("virtiofs-state-" + hashlib.sha256(
            "\n".join(sockets).encode()).hexdigest()[:16]))
        # TODO(#8613): CI downloads a pinned filestore-vhost package for
        # repeatable test runs without rebuilding vhost each time. Keep the
        # legacy paths equal until the package supports
        # PersistentStateDirectoryPath (see VIRTIOFS_FILESTORE_RESOURCE).
        paths = ("root", "sessions", "endpoints", "persistent_state")
        for name in paths:
            (statePath / name).mkdir(parents=True, exist_ok=True)

        # The local service opens RootPath / (PathPrefix + filesystemId).
        # Each socket serves its own filesystem: a symlink to the existing
        # directory we want to share.
        for _, path, socket_path in self.mount_paths:
            sharedPath = Path(path).resolve(strict=True)
            if not sharedPath.is_dir():
                raise ValueError("shared directory is not a directory: {}".format(sharedPath))
            export = statePath / "root" / ("nfs_" + os.path.basename(socket_path))
            if export.is_symlink():
                if export.resolve() != sharedPath:
                    raise ValueError("socket state belongs to another shared directory")
            else:
                export.symlink_to(sharedPath, target_is_directory=True)
        config = statePath / "vhost.txt"
        config.write_text('''VhostServiceConfig {
  ServiceEndpoints {}
  LocalServiceConfig {
    RootPath: %(root)s
    StatePath: %(sessions)s
    PathPrefix: "nfs_"
    OpenNodeByHandleEnabled: false
    NumThreads: 4
    AioConfig {
      Entries: 128
    }
  }
  EndpointStorageType: ENDPOINT_STORAGE_FILE
  EndpointStorageDir: %(endpoints)s
  HandleOpsQueuePath: %(persistent_state)s
  WriteBackCachePath: %(persistent_state)s
  DirectoryHandlesStoragePath: %(persistent_state)s
  DirectoryHandlesInitialDataSize: 1048576
}
''' % {name: json.dumps(str(statePath / name)) for name in paths})
        with PortManager() as ports:
            endpoint_port = ports.get_port()
            self.local_port = ports.get_port()
            self.virtiofs_server = Daemon(
                [self.virtiofs_server_binary, "--service", "local",
                 "--app-config", str(config), "--server-port", str(endpoint_port),
                 "--local-service-port", str(self.local_port)],
                output_path,
                timeout=180,
                **daemon_log_files(prefix="virtiofs-server-{}".format(tag), cwd=output_path))
            try:
                self.virtiofs_server.start()
                for _, _, socket_path in self.mount_paths:
                    filesystem = os.path.basename(socket_path)
                    self._run_client(self.local_port, [
                        "create", "--filesystem", filesystem, "--cloud", "test",
                        "--folder", "test", "--block-size", "4096", "--blocks-count", "26214400"])
                    self._run_client(endpoint_port, [
                        "startendpoint", "--filesystem", filesystem,
                        "--socket-path", os.path.abspath(socket_path), "--client-id", "virtiofs-shared"])
                    self._wait_for_socket(socket_path)
            except BaseException:
                self.stop()
                raise

    def _run_client(self, port, args):
        deadline = time.monotonic() + 200
        error = ""
        while time.monotonic() < deadline:
            if not self.daemon.is_alive():
                raise RuntimeError("filestore-vhost exited during startup")
            try:
                result = subprocess.run(
                    [get_virtiofs_client_binary(),
                     *args, "--server-port", str(port)],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=5)
                if result.returncode == 0:
                    return
                error = result.stdout.decode(errors="replace")
            except subprocess.TimeoutExpired as e:
                error = str(e)
            time.sleep(0.1)
        raise RuntimeError("filestore-client {} failed: {}".format(args[0], error))

    def stop(self, timeout=10):
        daemon = self.daemon.daemon
        if daemon is None:
            return

        self.stop_pid(
            self.tag,
            daemon.process.pid,
            is_alive=self.daemon.is_alive,
            timeout=timeout)

    def _wait_for_socket(self, socket_path, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not self.daemon.is_alive():
                raise RuntimeError(
                    "virtiofs-server exited before creating socket {}".format(
                        socket_path))

            try:
                mode = os.stat(socket_path).st_mode
                if stat.S_ISSOCK(mode):
                    return
            except OSError:
                pass

            time.sleep(0.1)

        raise RuntimeError(
            "virtiofs-server did not create socket {} in {} seconds".format(
                socket_path,
                timeout))

    @staticmethod
    def stop_pid(tag, pid, is_alive=None, timeout=10):
        logger.info("stop virtiofs-server %s with pid %s", tag, pid)
        try:
            pid = int(pid)
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            logger.info("virtiofs-server %s pid %s already exited", tag, pid)
            return
        except ValueError:
            logger.warning("invalid virtiofs-server %s pid %s", tag, pid)
            return

        if VirtioFsServer._wait_stopped(tag, pid, is_alive, timeout):
            return

        logger.warning(
            "virtiofs-server %s pid %s did not stop after SIGTERM", tag, pid)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            return

        VirtioFsServer._wait_stopped(tag, pid, is_alive, timeout)

    @staticmethod
    def cleanup_socket_files(socket_path):
        VirtioFsServer._unlink_path(socket_path)
        VirtioFsServer._unlink_path("{}.pid".format(socket_path))

    @staticmethod
    def _wait_stopped(tag, pid, is_alive, timeout):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not VirtioFsServer._pid_alive(pid, is_alive):
                return True

            time.sleep(0.1)

        logger.warning("virtiofs-server %s pid %s is still alive", tag, pid)
        return False

    @staticmethod
    def _pid_alive(pid, is_alive):
        if is_alive:
            return is_alive()

        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False

        return True

    @staticmethod
    def _unlink_path(path):
        try:
            os.unlink(path)
        except OSError as e:
            if e.errno != errno.ENOENT:
                raise


class VirtioFsServerSet:
    def __init__(self, virtiofs_server_binary, output_path, env_get, env_set):
        self.virtiofs_server_binary = virtiofs_server_binary
        self.output_path = output_path
        self.env_get = env_get
        self.env_set = env_set
        self.server = None

    def restart(self, mount_paths, seqno):
        mount_paths = [(tag, path, socket) for tag, path, socket in mount_paths if socket]
        if not mount_paths:
            return

        if self.server:
            self.stop_all()
        else:
            pid = self.env_get("VIRTIOFS_PID")
            if pid:
                VirtioFsServer.stop_pid("recipe", pid)

        for _, _, socket_path in mount_paths:
            VirtioFsServer.cleanup_socket_files(socket_path)

        logger.info("restart virtiofs-server")
        virtiofs = VirtioFsServer(self.virtiofs_server_binary, mount_paths)
        virtiofs.start(self.output_path, "migration-{}".format(seqno))

        self.server = virtiofs
        self.env_set("VIRTIOFS_PID", str(virtiofs.pid))

    def stop_all(self):
        if self.server:
            self.server.stop()
            self.server = None
