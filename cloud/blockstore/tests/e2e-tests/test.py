import json
import logging
import pytest
import os
import select
import signal
import shutil
import subprocess
import tempfile
import time

from contextlib import contextmanager
from pathlib import Path

import yatest.common as common
import contrib.ydb.tests.library.common.yatest_common as yatest_common

from contrib.ydb.core.protos.config_pb2 import TLogConfig
from cloud.blockstore.config.server_pb2 import TServerAppConfig, TServerConfig, TKikimrServiceConfig
from cloud.blockstore.config.client_pb2 import TClientConfig, TClientAppConfig
from cloud.blockstore.tests.python.lib.loadtest_env import LocalLoadTest
from cloud.blockstore.tests.python.lib.test_base import thread_count
from cloud.storage.core.protos.endpoints_pb2 import EEndpointStorageType
from google.protobuf.text_format import MessageToString


BLOCKSTORE_CLIENT_PATH = common.binary_path(
    "cloud/blockstore/apps/client/blockstore-client")


PRECONFIGURED_NBD_DEV_COUNT = 4


@pytest.fixture(autouse=True)
def load_nbd_module():
    # Netlink can create extra devices; reset them before the next test.
    def run(command):
        logging.info("Running NBD module command: %s", command)
        try:
            result = subprocess.run(
                command,
                check=True,
                capture_output=True,
                text=True,
                timeout=20,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
            logging.exception(
                "NBD module command failed: %s; stdout: %s; stderr: %s",
                command,
                e.stdout,
                e.stderr,
            )
            raise
        except OSError:
            logging.exception("Failed to start NBD module command: %s", command)
            raise
        logging.info(
            "NBD module command succeeded: %s; stdout: %s; stderr: %s",
            command,
            result.stdout,
            result.stderr,
        )

    run(["modprobe", "nbd", f"nbds_max={PRECONFIGURED_NBD_DEV_COUNT}"])
    yield
    run(["rmmod", "nbd"])


@pytest.fixture
def nbd_netlink():
    return True


@pytest.fixture
def nbs_config(request):
    marker = request.node.get_closest_marker("nbs_config")
    return marker.kwargs if marker is not None else {}


@pytest.fixture
def nbd_request_timeout(nbs_config):
    return nbs_config.get("nbd_request_timeout", 10)


@pytest.fixture
def max_zero_blocks_sub_request_size(nbs_config):
    return nbs_config.get("max_zero_blocks_sub_request_size")


@pytest.fixture
def endpoints_dir():
    path = Path(common.output_path()) / f"endpoints-{hash(common.context.test_name)}"
    path.mkdir(exist_ok=True)
    return path


@pytest.fixture
def sockets_dir():
    # Keep Unix socket paths short and the directory alive until env stops.
    with tempfile.TemporaryDirectory(dir="/tmp") as path:
        logging.info("Created temporary dir %s", path)
        yield Path(path)


@pytest.fixture
def env_factory(
        load_nbd_module,
        endpoints_dir,
        sockets_dir,
        nbd_netlink,
        nbd_request_timeout,
        max_zero_blocks_sub_request_size,
):
    server_config_patch = TServerConfig()
    server_config_patch.NbdEnabled = True
    if nbd_netlink:
        server_config_patch.NbdNetlink = True
        server_config_patch.NbdRequestTimeout = nbd_request_timeout * 1000
        server_config_patch.NbdConnectionTimeout = 600 * 1000
    server_config_patch.EndpointStorageType = EEndpointStorageType.ENDPOINT_STORAGE_FILE
    server_config_patch.EndpointStorageDir = str(endpoints_dir)
    server_config_patch.AllowAllRequestsViaUDS = True
    server_config_patch.UnixSocketPath = str(sockets_dir / "grpc.sock")
    server_config_patch.VhostEnabled = False
    server_config_patch.NbdDevicePrefix = "/dev/nbd"
    server_config_patch.AutomaticNbdDeviceManagement = True
    server = TServerAppConfig()
    server.ServerConfig.CopyFrom(server_config_patch)
    server.ServerConfig.ThreadsCount = thread_count()
    server.ServerConfig.StrictContractValidation = True
    if max_zero_blocks_sub_request_size:
        server.ServerConfig.MaxZeroBlocksSubRequestSize = max_zero_blocks_sub_request_size
    server.KikimrServiceConfig.CopyFrom(TKikimrServiceConfig())

    log_config = TLogConfig()
    log_config.Entry.add(Component=b"BLOCKSTORE_NBD", Level=7)

    @contextmanager
    def create_env():
        env = LocalLoadTest(
            endpoint="",
            server_app_config=server,
            use_in_memory_pdisks=True,
            log_config=log_config)
        try:
            yield env
        finally:
            env.tear_down()

    return create_env


@pytest.fixture
def env(env_factory):
    with env_factory() as environment:
        yield environment


def create_client_runner(env):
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
            text=True,
            timeout=kwargs.get("timeout"),
        )

        logging.info("Stdout: %s", result.stdout)
        logging.info("Stderr: %s", result.stderr)
        return result

    return run


@pytest.fixture
def nbs_cli(env):
    return create_client_runner(env)


def log_called_process_error(exc):
    logging.error(
        "Failed %s, stdout: %s, stderr: %s",
        str(exc.args),
        exc.stderr,
        exc.stdout,
        exc_info=exc,
    )


@pytest.mark.parametrize("nbd_netlink", [True, False], ids=["netlink", "ioctl"])
def test_free_device_allocation(nbs_cli, nbd_netlink):
    disk = "disk"
    block_size = 4096
    blocks_count = 1024
    socket = "/tmp/sock"
    nbds_max = PRECONFIGURED_NBD_DEV_COUNT

    def createvolume(i):
        return nbs_cli(
            "createvolume",
            "--disk-id",
            disk + str(i),
            "--blocks-count",
            str(blocks_count),
            "--block-size",
            str(block_size)
        ).returncode

    def startendpoint(i):
        return nbs_cli(
            "startendpoint",
            "--disk-id",
            disk + str(i),
            "--socket",
            socket + str(i),
            "--ipc-type",
            "nbd",
            "--persistent",
            "--nbd-device"
        ).returncode

    try:
        for i in range(0, nbds_max):
            assert createvolume(i) == 0
            assert startendpoint(i) == 0

        if nbd_netlink:
            # netlink implementation can allocate new devices on the fly,
            # so we should be able to go beyond configured limit
            assert createvolume(nbds_max) == 0
            assert startendpoint(nbds_max) == 0
        else:
            # ioctl implementation won't be able to find free device
            assert createvolume(nbds_max) == 0
            assert startendpoint(nbds_max) != 0

    except subprocess.CalledProcessError as e:
        log_called_process_error(e)
        raise

    finally:
        for i in range(0, nbds_max + 1):
            nbs_cli(
                "stopendpoint",
                "--socket",
                socket + str(i),
            )

            nbs_cli(
                "destroyvolume",
                "--disk-id",
                disk + str(i),
                input=disk+str(i),
            )


def wait_for_fio(proc, status_file, file):
    decoder = json.JSONDecoder()

    def io_completed():
        assert proc.poll() is None, f"fio exited before completing any requests: {proc.stdout.read()!r}"
        reports = status_file.read_text().lstrip()
        # fio appends each periodic status as a separate object
        while reports:
            try:
                report, end = decoder.raw_decode(reports)
            except json.JSONDecodeError:
                break   # probably still be writing the last report
            if any(
                job[direction]["io_bytes"] > 0
                for job in report["jobs"]
                for direction in ("read", "write")
            ):
                return True
            reports = reports[end:].lstrip()
        return False

    common.wait_for(
        io_completed,
        timeout=10,
        sleep_time=0.1,
        fail_message=f"fio did not complete any requests on {file}",
    )


def stop_fio(proc, stop_file, status_file):
    assert proc.poll() is None, f"fio exited before operation completed: {proc.stdout.read()!r}"
    stop_file.touch()
    output, _ = proc.communicate(timeout=60)
    assert proc.returncode == 0, (output, status_file.read_text())


@contextmanager
def run_load(file, block_size, rw, iodepth=32):
    with tempfile.TemporaryDirectory(prefix="fio-") as directory:
        work_dir = Path(directory)
        stop_file = work_dir / "stop"
        status_file = work_dir / "status.json"
        status_file.touch()
        args = [
            "fio",
            "--name=fio",
            "--thread=1",   # keep worker in the process we kill on failure
            "--ioengine=libaio",
            "--direct=1",
            "--time_based=1",
            "--rw=" + rw,
            "--rwmixread=50",
            "--filename=" + file,
            "--runtime=300",
            "--blocksize=" + str(block_size),
            "--iodepth=" + str(iodepth),
            "--output-format=json",
            "--status-interval=1",
            f"--output={status_file}",
            f"--trigger-file={stop_file}",
            f"--aux-path={work_dir}",
        ]

        with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
            try:
                wait_for_fio(proc, status_file, file)
                yield
                stop_fio(proc, stop_file, status_file)
            finally:
                if proc.poll() is None:
                    proc.kill()


def wait_for_nbd_reconnect(kernel_log_fd, device, timeout=60):
    message = f"{Path(device).name}: reconnected socket"
    expected = message.encode()
    deadline = time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        readable, _, _ = select.select([kernel_log_fd], [], [], remaining)
        if readable and expected in os.read(kernel_log_fd, 8192):
            return
    raise AssertionError(f"Timed out waiting for {device} reconnect")


def force_nbd_reconnect_under_load(
        env,
        device,
        downtime,
        block_size=4096,
        rw="randrw",
        watch_device=None,
):
    with run_load(device, block_size, rw):
        kernel_log_fd = os.open("/dev/kmsg", os.O_RDONLY | os.O_NONBLOCK)
        try:
            os.lseek(kernel_log_fd, 0, os.SEEK_END)
            pid = env.nbs.pid
            os.kill(pid, signal.SIGSTOP)
            try:
                time.sleep(downtime)
            finally:
                os.kill(pid, signal.SIGCONT)
            wait_for_nbd_reconnect(kernel_log_fd, watch_device or device)
        finally:
            os.close(kernel_log_fd)


@pytest.mark.nbs_config(nbd_request_timeout=2)
def test_nbd_reconnect(env, nbs_cli, nbd_request_timeout):
    disk_id = "disk0"
    block_size = 4096
    blocks_count = 1024
    nbd_device = "/dev/nbd0"
    socket = "/tmp/nbd.sock"
    request_timeout = nbd_request_timeout
    nbs_downtime = request_timeout + 2
    reconnects = 3
    nbs_runtime_between_reconnects = request_timeout

    try:
        result = nbs_cli(
            "createvolume",
            "--disk-id",
            disk_id,
            "--blocks-count",
            str(blocks_count),
            "--block-size",
            str(block_size),
        )
        assert result.returncode == 0

        result = nbs_cli(
            "startendpoint",
            "--disk-id",
            disk_id,
            "--socket",
            socket,
            "--ipc-type",
            "nbd",
            "--persistent",
            "--nbd-device",
            nbd_device
        )
        assert result.returncode == 0

        for i in range(0, reconnects):
            force_nbd_reconnect_under_load(
                env,
                nbd_device,
                nbs_downtime,
                block_size,
            )

            time.sleep(nbs_runtime_between_reconnects)

    except subprocess.CalledProcessError as e:
        log_called_process_error(e)
        raise

    finally:
        nbs_cli(
            "stopendpoint",
            "--socket",
            socket,
        )

        result = nbs_cli(
            "destroyvolume",
            "--disk-id",
            disk_id,
            input=disk_id,
        )


# mapper can race with ioctl capacity change, skip this combination for now
@pytest.mark.parametrize(
    "nbd_netlink, mapped",
    [
        pytest.param(True, True, id="netlink-mapped"),
        pytest.param(True, False, id="netlink-raw"),
        pytest.param(False, False, id="ioctl-raw"),
    ],
)
@pytest.mark.nbs_config(nbd_request_timeout=2)
def test_resize_device(env, nbs_cli, nbd_netlink, nbd_request_timeout, mapped, sockets_dir):
    command_timeout = 60
    if mapped:
        subprocess.run(["modprobe", "dm_mod"], check=True, timeout=command_timeout)

    disk_id = "resize-disk"
    block_size = 4096
    blocks_count = 1024
    new_blocks_count = blocks_count * 2
    new_size = new_blocks_count * block_size
    backing_device = "/dev/nbd0"
    device = "/dev/dm-nbd0" if mapped else backing_device
    socket = str(sockets_dir / "nbd.sock")
    pattern = b"x"

    def start_endpoint():
        result = nbs_cli(
            "startendpoint", "--disk-id", disk_id, "--socket", socket,
            "--ipc-type", "nbd", "--persistent", "--nbd-device", device,
            timeout=command_timeout,
        )
        assert result.returncode == 0, result.stdout or result.stderr

    def stop_endpoint():
        result = nbs_cli("stopendpoint", "--socket", socket, timeout=command_timeout)
        assert result.returncode == 0, result.stdout or result.stderr

    def fill_device(size):
        subprocess.run(
            ["dd", f"of={device}", "bs=1M", "iflag=fullblock", "oflag=direct", "status=none"],
            input=pattern * size,
            check=True, timeout=command_timeout,
        )

    def check_device(expected_size):
        size = subprocess.check_output(["blockdev", "--getsize64", device], timeout=command_timeout)
        assert int(size) == expected_size
        actual = subprocess.check_output(
            ["dd", f"if={device}", "bs=1M", "iflag=direct", "status=none"],
            timeout=command_timeout,
        )
        assert actual == pattern * expected_size

    try:
        result = nbs_cli(
            "createvolume", "--disk-id", disk_id, "--blocks-count", str(blocks_count),
            "--block-size", str(block_size), timeout=command_timeout,
        )
        assert result.returncode == 0, result.stdout or result.stderr
        start_endpoint()

        # only mapped devices support online resize
        with run_load(device, block_size, "rw"):
            result = nbs_cli(
                "resizevolume", "--disk-id", disk_id, "--blocks-count", str(new_blocks_count), timeout=command_timeout,
            )
            assert result.returncode == 0, result.stdout or result.stderr
            result = nbs_cli("refreshendpoint", "--socket", socket, timeout=command_timeout)
            if mapped:
                assert result.returncode == 0, result.stdout or result.stderr
            else:
                assert result.returncode != 0
                assert "E_PRECONDITION_FAILED" in result.stdout

        # verify capacity and io after resize
        expected_size = new_size if mapped else blocks_count * block_size
        fill_device(expected_size)
        check_device(expected_size)

        if nbd_netlink:
            # verify capacity and io after reconnect
            force_nbd_reconnect_under_load(
                env,
                device,
                nbd_request_timeout + 2,
                rw="read",
                watch_device=backing_device if mapped else None,
            )
            check_device(expected_size)

            # verify capacity and io after nbs restart
            env.nbs.restart()
            result = nbs_cli("listendpoints", "--wait-for-restoring", timeout=command_timeout)
            assert result.returncode == 0, result.stdout or result.stderr
            assert socket in result.stdout
            check_device(expected_size)

        # stop/start must expose the new capacity for all device types
        stop_endpoint()
        start_endpoint()
        fill_device(new_size)
        check_device(new_size)
        if not mapped:
            result = nbs_cli("refreshendpoint", "--socket", socket, timeout=command_timeout)
            assert result.returncode == 0, result.stdout or result.stderr
    finally:
        stop_endpoint()
        nbs_cli("destroyvolume", "--disk-id", disk_id, input=disk_id, timeout=command_timeout)


def test_do_not_restore_endpoint_with_missing_volume(env_factory, endpoints_dir):
    # Scenario:
    # 1. run nbs
    # 2. create volume and start endpoint
    # 4. copy endpoint to backup folder
    # 5. stop endpoint and remove volume
    # 6. stop nbs
    # 7. copy endpoint from backup folder to endpoints folder
    # 8. run nbs
    # 9. check that endpoint was removed from endpoints folder
    backup_endpoints_dir = endpoints_dir.with_name(f"backup-{endpoints_dir.name}")

    volume_name = "example-disk"
    block_size = 4096
    blocks_count = 10000
    nbd_device = "/dev/nbd0"
    socket_path = "/tmp/nbd.sock"
    with env_factory() as env:
        nbs_cli = create_client_runner(env)
        try:
            result = nbs_cli(
                "createvolume",
                "--disk-id",
                volume_name,
                "--blocks-count",
                str(blocks_count),
                "--block-size",
                str(block_size),
            )
            assert result.returncode == 0

            result = nbs_cli(
                "startendpoint",
                "--disk-id",
                volume_name,
                "--socket",
                socket_path,
                "--ipc-type",
                "nbd",
                "--persistent",
                "--nbd-device",
                nbd_device
            )
            assert result.returncode == 0

            shutil.copytree(endpoints_dir, backup_endpoints_dir)

        except subprocess.CalledProcessError as e:
            log_called_process_error(e)
            raise
        finally:
            nbs_cli(
                "stopendpoint",
                "--socket",
                socket_path,
            )

            nbs_cli(
                "destroyvolume",
                "--disk-id",
                volume_name,
                input=volume_name,
            )

    shutil.rmtree(endpoints_dir)
    shutil.copytree(backup_endpoints_dir, endpoints_dir)
    with env_factory() as env:
        nbs_cli = create_client_runner(env)
        try:
            result = nbs_cli(
                "listendpoints",
                "--wait-for-restoring",
            )
            assert result.returncode == 0
            assert 0 == len(os.listdir(endpoints_dir))
        finally:
            nbs_cli(
                "stopendpoint",
                "--socket",
                socket_path,
            )


def test_restore_endpoint_when_socket_directory_does_not_exist(env, nbs_cli):
    # Scenario:
    # 1. run nbs
    # 2. create volume and start endpoint
    # 4. copy endpoint to backup directory
    # 5. stop endpoint
    # 6. stop nbs
    # 7. copy endpoint from backup directory to endpoints directory
    # 8. remove socket directory
    # 8. run nbs
    # 9. check that endpoint was restored
    volume_name = "example-disk"
    block_size = 4096
    blocks_count = 10000
    nbd_device = Path("/dev/nbd0")
    socket_dir = Path("/tmp") / volume_name
    socket_path = socket_dir / "nbd.sock"
    try:
        socket_dir.mkdir()

        result = nbs_cli(
            "createvolume",
            "--disk-id",
            volume_name,
            "--blocks-count",
            str(blocks_count),
            "--block-size",
            str(block_size),
        )
        assert result.returncode == 0

        result = nbs_cli(
            "startendpoint",
            "--disk-id",
            volume_name,
            "--socket",
            socket_path,
            "--ipc-type",
            "nbd",
            "--persistent",
            "--nbd-device",
            nbd_device
        )
        assert result.returncode == 0

        shutil.rmtree(socket_dir)

        env.nbs.restart()

        result = nbs_cli(
            "listendpoints",
            "--wait-for-restoring",
        )
        assert result.returncode == 0
        assert socket_path.exists()

    except subprocess.CalledProcessError as e:
        log_called_process_error(e)
        raise
    finally:
        nbs_cli(
            "stopendpoint",
            "--socket",
            socket_path,
        )


@pytest.mark.nbs_config(max_zero_blocks_sub_request_size=512 * 1024 * 1024)
def test_discard_device(nbs_cli):
    volume_name = "example-disk"
    block_size = 4096
    blocks_count = 1310720
    volume_size = blocks_count * block_size
    nbd_device = "/dev/nbd0"
    socket_path = "/tmp/nbd.sock"
    try:
        result = nbs_cli(
            "createvolume",
            "--disk-id",
            volume_name,
            "--blocks-count",
            str(blocks_count),
            "--block-size",
            str(block_size),
        )
        assert result.returncode == 0

        result = nbs_cli(
            "startendpoint",
            "--disk-id",
            volume_name,
            "--socket",
            socket_path,
            "--ipc-type",
            "nbd",
            "--persistent",
            "--nbd-device",
            nbd_device,
        )
        assert result.returncode == 0

        result = common.execute(
            ["blockdev", "--getsize64", nbd_device],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT)

        assert result.returncode == 0
        disk_size = int(result.stdout)
        assert volume_size == disk_size

        # discard all bytes
        result = common.execute(
            ["blkdiscard", nbd_device],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT)
        assert result.returncode == 0

        # discard 2 GiB with unaligned offset in the first and last block
        length = 2 * 1024 * 1024 * 1024
        sector_size = 512
        result = common.execute(
            ["blkdiscard", "-o", str(sector_size), "-l", str(length), nbd_device],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT)
        assert result.returncode == 0

        # discard ~2 GiB with unaligned offset in the last block
        result = common.execute(
            ["blkdiscard", "-l", str(length + sector_size), nbd_device],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT)
        assert result.returncode == 0

        # discard ~2 GiB with unaligned offset in the first block
        result = common.execute(
            ["blkdiscard", "-o", str(sector_size), "-l", str(length - sector_size), nbd_device],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT)
        assert result.returncode == 0

    except subprocess.CalledProcessError as e:
        log_called_process_error(e)
        raise
    finally:
        nbs_cli(
            "stopendpoint",
            "--socket",
            socket_path,
        )

        result = nbs_cli(
            "destroyvolume",
            "--disk-id",
            volume_name,
            input=volume_name,
        )
