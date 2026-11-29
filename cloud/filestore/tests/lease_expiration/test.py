import logging
import os
import pathlib
import re
import requests
import tempfile
import time
import uuid

from retrying import retry

import library.python.fs as fs

import yatest.common as common

from contrib.ydb.core.protos.node_broker_pb2 import TConfig as TNodeBrokerConfig
from contrib.ydb.core.protos import msgbus_pb2 as ydb_msgbus
from contrib.ydb.public.api.protos.draft.ydb_tablet_pb2 import ExecuteTabletMiniKQLRequest
from contrib.ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds as YdbStatusIds
from contrib.ydb.tests.library.common.wait_for import wait_for

from cloud.storage.core.protos.endpoints_pb2 import EEndpointStorageType
from cloud.storage.core.tools.testing.qemu.lib.common import SshToGuest, get_mount_paths, get_qemu_kvm, get_qemu_firmware
from cloud.storage.core.tools.testing.qemu.lib.qemu import Qemu

from cloud.filestore.config.server_pb2 import TServerAppConfig, TKikimrServiceConfig
from cloud.filestore.config.vhost_pb2 import \
    TVhostAppConfig, TVhostServiceConfig, TServiceEndpoint
from cloud.filestore.tests.python.lib.client import FilestoreCliClient, create_endpoint
from cloud.filestore.tests.python.lib.daemon_config import FilestoreServerConfigGenerator, FilestoreVhostConfigGenerator
from cloud.filestore.tests.python.lib.server import FilestoreServer, wait_for_filestore_server
from cloud.filestore.tests.python.lib.vhost import FilestoreVhost, wait_for_filestore_vhost
from cloud.storage.core.tests.ydb import Ydb

logger = logging.getLogger(__name__)

# The test needs the ydbd built from contrib/ydb, not the prebuilt one: NodeBroker
# clamps the epoch duration to MIN_LEASE_DURATION, which is 5 minutes upstream and
# is reduced to 30 seconds only by our patch import-ydb/patches/pr-5372.patch
YDB_BINARY_PATH = "contrib/ydb/apps/ydbd/ydbd"

RETRY_COUNT = 100
WAIT_TIMEOUT_MS = 2000  # 2 sec
EPOCH_DURATION_US = 30 * 10**6  # 30 sec
# NodeBroker lease expiration timeout
#
# Add 100 seconds to give the system enough time to shut down after lease
# expiration
NODE_LEASE_EXPIRATION_TIMEOUT_SECONDS = 2 * EPOCH_DURATION_US / 10**6 + 100
# NodeBroker lease expiration exit code
NODE_LEASE_EXPIRATION_EXIT_CODE = 2
NODE_BROKER_TABLET_ID = 72057594037936129
# Keys of the NodeBroker local DB Params table, see EParamKey in
# contrib/ydb/core/mind/node_broker__scheme.h
NODE_BROKER_PARAM_KEY_CURRENT_EPOCH_END = 5
NODE_BROKER_PARAM_KEY_NEXT_EPOCH_END = 6


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def mkdir(ssh: SshToGuest, dir: str):
    return ssh("sudo mkdir -p {}".format(dir))


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def mount(ssh: SshToGuest, dir: str):
    return ssh("sudo mount -t virtiofs fs0 {} -o rw".format(dir))


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def create_file(ssh: SshToGuest, dir: str, file_name: str):
    return ssh(f"sudo touch {dir}/{file_name}")


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def touch_file_in_background(ssh: SshToGuest, dir: str, file_name: str):
    return ssh(
        f"tmux new-session -d 'while true; do sudo dd if=/dev/urandom \
        of={dir}/{file_name} bs=1M count=1 oflag=direct status=none; done'"
    )


class QemuWithWorkload:
    def __init__(self, vhost_socket):
        rootfs = common.build_path(
            "cloud/storage/core/tools/testing/qemu/image-noble/rootfs.img"
        )
        self.qemu = Qemu(
            qemu_kvm=get_qemu_kvm(),
            qemu_firmware=get_qemu_firmware(),
            rootfs=rootfs,
            kernel=None,
            kcmdline=None,
            initrd=None,
            mem="4G",
            proc=8,
            virtio='fs',
            qemu_options=[],
            vhost_socket=vhost_socket,
            enable_kvm=True,
        )

    def start(self):
        self.qemu.set_mount_paths(get_mount_paths())
        self.qemu.start()

        ssh_key = common.source_path(
            "cloud/storage/core/tools/testing/qemu/keys/id_rsa"
        )
        new_ssh_key = common.work_path(os.path.basename(ssh_key))
        fs.copy_file(ssh_key, new_ssh_key)
        os.chmod(new_ssh_key, 0o0600)

        ssh = SshToGuest(user="qemu",
                         port=self.qemu.get_ssh_port(),
                         key=new_ssh_key)

        virtiofs_mount_path = "/mnt/fs0"
        mkdir(ssh, virtiofs_mount_path)
        mount(ssh, virtiofs_mount_path)
        # Sanity check
        create_file(ssh, virtiofs_mount_path, "file")
        # Actual workload. We need workload to keep filestore-vhost busy,
        # otherwise, if no requests are in flight at lease expiration,
        # the possible hang won’t reproduce
        for i in range(3):
            touch_file_in_background(ssh, virtiofs_mount_path, "file")

    def stop(self):
        self.qemu.stop()


def query_monitoring(ydb, path):
    r = requests.get(f"http://localhost:{ydb.mon_port}/{path}", timeout=10)
    r.raise_for_status()
    return r.text


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def update_node_broker_param(ydb, key, value):
    # The legacy LocalMKQL message bus call was removed from YDB, and there is
    # no monitoring page that can write to a tablet local DB (the viewer query
    # page runs KQL via KQP and can't reach tablet local tables). So use the
    # ExecuteTabletMiniKQL call of the TabletService, which is its replacement
    program = f"""
        (
        (let key '('('Key (Uint32 '{key}))))
        (let value '('Value (Uint64 '{value})))
        (let ret (AsList (UpdateRow 'Params key '(value))))
        (return ret)
        )
        """

    response = ydb.client.tablet_service.ExecuteTabletMiniKQL(
        ExecuteTabletMiniKQLRequest(
            tablet_id=NODE_BROKER_TABLET_ID,
            program=program,
        )
    )
    assert YdbStatusIds.SUCCESS == response.status, response.issues


def update_current_epoch_end(ydb, current_epoch_end_us):
    update_node_broker_param(
        ydb,
        NODE_BROKER_PARAM_KEY_CURRENT_EPOCH_END,
        current_epoch_end_us,
    )


def update_next_epoch_end(ydb, next_epoch_end_us):
    update_node_broker_param(
        ydb,
        NODE_BROKER_PARAM_KEY_NEXT_EPOCH_END,
        next_epoch_end_us,
    )


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def wait_for_node_broker_generation(ydb, min_generation):
    text = query_monitoring(ydb, f"tablets?TabletID={NODE_BROKER_TABLET_ID}")
    match = re.search(r"Tablet generation: (\d+)", text)
    assert match is not None, "Tablet generation is not found on the page"

    generation = int(match.group(1))
    assert generation >= min_generation
    return generation


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def request_node_broker_restart(ydb):
    query_monitoring(ydb, f"tablets?RestartTabletID={NODE_BROKER_TABLET_ID}")


def restart_node_broker_tablet(ydb):
    # The legacy TabletKillRequest message bus call was removed from YDB, so
    # restart the tablet via the monitoring page. The page doesn't wait for
    # the tablet to restart, so wait for the tablet generation to grow
    prev_generation = wait_for_node_broker_generation(ydb, 0)
    request_node_broker_restart(ydb)
    wait_for_node_broker_generation(ydb, prev_generation + 1)


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def update_epoch_duration_via_console(ydb, epoch_duration_us):
    node_broker_config = TNodeBrokerConfig()
    node_broker_config.EpochDuration = epoch_duration_us

    req = ydb_msgbus.TConsoleRequest()
    action = req.ConfigureRequest.Actions.add()
    action.AddConfigItem.ConfigItem.Config.NodeBrokerConfig.CopyFrom(
        node_broker_config
    )

    response = ydb.client.invoke(req, "ConsoleRequest")
    assert YdbStatusIds.SUCCESS == response.Status.Code


@retry(stop_max_attempt_number=RETRY_COUNT, wait_fixed=WAIT_TIMEOUT_MS)
def ensure_epoch_duration_updated(ydb, epoch_duration_us):
    epoch_duration_seconds = epoch_duration_us // 10**6

    text = query_monitoring(
        ydb,
        f"tablets/app?TabletID={NODE_BROKER_TABLET_ID}")
    match = re.search(r"EpochDuration: (\S+)", text)
    assert match is not None, "EpochDuration is not found on the page"
    # NodeBroker silently clamps the epoch duration to MIN_LEASE_DURATION
    assert match.group(1).startswith(f"{epoch_duration_seconds}."), \
        f"NodeBroker EpochDuration is {match.group(1)}, " \
        f"expected {epoch_duration_seconds}s"


def setup_ydb(binary_path):
    os.environ["YDB_DEFAULT_LOG_LEVEL"] = "DEBUG"

    return Ydb.start(
        binary_path=binary_path,
        use_in_memory_pdisks=False)


def setup_filestore_server(ydb):
    ydb_domain = ydb.domains_txt.Domain[0].Name

    filestore_server_binary_path = common.binary_path(
        "cloud/filestore/apps/server/filestore-server"
    )

    server_config = TServerAppConfig()
    server_config.KikimrServiceConfig.CopyFrom(TKikimrServiceConfig())

    server_unix_socket_path = str(
        pathlib.Path(tempfile.mkdtemp(dir="/tmp")) / "filestore.sock"
    )
    server_config.ServerConfig.UnixSocketPath = server_unix_socket_path

    filestore_server_configurator = FilestoreServerConfigGenerator(
        binary_path=filestore_server_binary_path,
        app_config=server_config,
        service_type="kikimr",
        verbose=True,
        kikimr_port=ydb.port,
        domain=ydb_domain,
    )
    filestore_server_configurator.generate_configs(
        ydb.domains_txt,
        ydb.names_txt,
    )

    filestore_server = FilestoreServer(
        configurator=filestore_server_configurator,
        kikimr_binary_path=ydb.binary_path,
        dynamic_storage_pools=ydb.dynamic_storage_pools,
    )
    filestore_server.start()
    wait_for_filestore_server(
        filestore_server,
        filestore_server_configurator.port,
    )

    return server_config, filestore_server_configurator, filestore_server


def setup_filestore_vhost(ydb, server_config):
    ydb_domain = ydb.domains_txt.Domain[0].Name

    filestore_vhost_binary_path = common.binary_path(
        "cloud/filestore/apps/vhost/filestore-vhost"
    )

    config = TVhostAppConfig()
    config.ServerConfig.CopyFrom(server_config.ServerConfig)

    uid = str(uuid.uuid4())
    endpoint_storage_dir = common.work_path() + '/endpoints-' + uid
    pathlib.Path(endpoint_storage_dir).mkdir(parents=True, exist_ok=True)

    config.VhostServiceConfig.CopyFrom(TVhostServiceConfig())
    config.VhostServiceConfig.EndpointStorageType = \
        EEndpointStorageType.ENDPOINT_STORAGE_FILE
    config.VhostServiceConfig.EndpointStorageDir = endpoint_storage_dir
    config.VhostServiceConfig.ServiceEndpoints.append(TServiceEndpoint())

    filestore_vhost_configurator = FilestoreVhostConfigGenerator(
        binary_path=filestore_vhost_binary_path,
        app_config=config,
        service_type="kikimr",
        verbose=True,
        kikimr_port=ydb.port,
        domain=ydb_domain,
    )

    filestore_vhost = FilestoreVhost(filestore_vhost_configurator)
    filestore_vhost.start()
    wait_for_filestore_vhost(
        filestore_vhost,
        filestore_vhost_configurator.port,
    )

    return filestore_vhost_configurator, endpoint_storage_dir, filestore_vhost


def create_filesystem_and_start_endpoint(
    endpoint_storage_dir,
    filestore_server_port,
    filestore_vhost_port,
):
    filestore_client_path = common.binary_path(
        "cloud/filestore/apps/client/filestore-client")

    client = FilestoreCliClient(
        filestore_client_path,
        filestore_server_port,
        vhost_port=filestore_vhost_port,
        verbose=True,
        cwd=common.output_path(),
    )

    filesystem_id = "fs0"
    client.create(filesystem_id, "test_cloud", "test_folder")

    vhost_socket = create_endpoint(
        client,
        filesystem_id,
        "/tmp",
        "test.vhost",
        endpoint_storage_dir,
    )

    return vhost_socket


def test_vhost_lease_expiration():
    ydb = setup_ydb(common.binary_path(YDB_BINARY_PATH))

    # Update the epoch duration (default is 1 hour), as it is obviously too long
    # for the test
    update_epoch_duration_via_console(ydb, EPOCH_DURATION_US)
    ensure_epoch_duration_updated(ydb, EPOCH_DURATION_US)

    # Patch the current and next epoch end times in the NodeBroker local DB to
    # shorten the current epoch, because the first epoch always lasts an hour
    # Use current time in us + 100 seconds
    current_epoch_end_us = time.time_ns() // 1000 + 100 * 10**6
    update_current_epoch_end(ydb, current_epoch_end_us)
    next_epoch_end_us = current_epoch_end_us + EPOCH_DURATION_US
    update_next_epoch_end(ydb, next_epoch_end_us)

    # Restart the NodeBroker because it loads the current epoch from the local
    # DB only at startup
    restart_node_broker_tablet(ydb)
    # Wait until NodeBroker is ready
    ensure_epoch_duration_updated(ydb, EPOCH_DURATION_US)

    server_config, filestore_server_configurator, filestore_server = \
        setup_filestore_server(ydb)

    filestore_vhost_configurator, endpoint_storage_dir, filestore_vhost = \
        setup_filestore_vhost(
            ydb,
            server_config,
        )

    vhost_socket = create_filesystem_and_start_endpoint(
        endpoint_storage_dir,
        filestore_server_configurator.port,
        filestore_vhost_configurator.port,
    )

    qemu = QemuWithWorkload(vhost_socket)
    qemu.start()

    # Stop YDB to force subsequent lease expiration
    ydb.stop()

    # Wait until the lease expires
    for service in [filestore_vhost, filestore_server]:
        assert wait_for(
            lambda: not service.is_alive(),
            NODE_LEASE_EXPIRATION_TIMEOUT_SECONDS,
        )
        assert NODE_LEASE_EXPIRATION_EXIT_CODE == service.daemon.exit_code

    qemu.stop()
