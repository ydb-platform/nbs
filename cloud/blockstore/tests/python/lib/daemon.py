import json
import os
import requests
import socket
import time

from .config import NbsConfigurator

from cloud.storage.core.tests.ydb import Ydb
from cloud.storage.core.tools.common.python.core_pattern import core_pattern
from cloud.storage.core.tools.common.python.daemon import Daemon

import yatest.common as yatest_common


from contrib.ydb.tests.library.harness.kikimr_runner import get_unique_path_for_current_test, \
    ensure_path_exists


def _match(labels, query):
    for name, value in query.items():
        v = labels.get(name)
        if v is None or v != value:
            return False
    return True


class _Counters:

    def __init__(self, data):
        self.__data = data

    def find(self, query):
        for s in self.__data["sensors"]:
            if _match(s.get("labels", {}), query):
                return s

        return None

    def find_all(self, query):
        r = []
        for s in self.__data["sensors"]:
            if _match(s.get("labels", {}), query):
                r.append(s)
        return r

    def __rep__(self):
        return json.dumps(self.__data)

    def __str__(self):
        return json.dumps(self.__data, indent=4)


def get_counters(mon_port):
    url = f"http://localhost:{mon_port}/counters/counters=blockstore/json"
    r = requests.get(url, timeout=10)
    r.raise_for_status()

    return _Counters(r.json())


class Nbs(Daemon):

    def __init__(self, mon_port, server_port, commands, cwd):
        self.__mon_port = mon_port
        self.__port = server_port

        super(Nbs, self).__init__(
            commands=commands,
            cwd=cwd,
            ping_path='/blockstore',
            ping_port=mon_port,
            ping_success_codes=[200],
            core_pattern=core_pattern(commands[0][0], cwd))

    @property
    def port(self):
        return self.__port

    @property
    def mon_port(self):
        return self.__mon_port

    @property
    def counters(self):
        return get_counters(self.mon_port)


class DiskAgent(Daemon):

    def __init__(self, mon_port, server_port, commands, cwd, config_path):
        self.__mon_port = mon_port
        self.__port = server_port
        self.__config_path = config_path

        super(DiskAgent, self).__init__(
            commands=commands,
            cwd=cwd,
            ping_path='/blockstore/disk_agent',
            ping_port=mon_port,
            ping_success_codes=[200],
            core_pattern=core_pattern(commands[0][0], cwd))

    @property
    def port(self):
        return self.__port

    @property
    def mon_port(self):
        return self.__mon_port

    @property
    def config_path(self):
        return self.__config_path

    @property
    def counters(self):
        return get_counters(self.mon_port)

    def is_registered(self):
        url = f"http://localhost:{self.mon_port}/blockstore/disk_agent"
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        return r.text.find('Registered') != -1

    def wait_for_registration(self, delay_sec=1, max_retry_number=None):
        i = 0
        while True:
            if self.is_registered():
                return True
            i += 1
            if max_retry_number is not None and i >= max_retry_number:
                break
            time.sleep(delay_sec)

        return False


def start_nbs(
        config: NbsConfigurator,
        name='nbs-server',
        ydb_ssl_port=None,
        extra_params=()):
    # NBS_SERVER_BINARY lets another build of the server run the same tests
    exe_path = yatest_common.binary_path(os.environ.get(
        "NBS_SERVER_BINARY",
        "cloud/blockstore/apps/server/nbsd"))

    cwd = get_unique_path_for_current_test(
        output_path=yatest_common.output_path(),
        sub_folder=f"{name}-{config.ic_port}"
    )
    ensure_path_exists(cwd)

    config_path = get_unique_path_for_current_test(
        output_path=cwd,
        sub_folder="cfg"
    )
    ensure_path_exists(config_path)

    config.install(config_path, ydb_ssl_port=ydb_ssl_port)

    commands = [exe_path] + config.params + list(extra_params)

    nbs = Nbs(
        mon_port=config.mon_port,
        server_port=config.server_port,
        commands=[commands],
        cwd=cwd,
    )

    nbs.start()

    return nbs


def start_disk_agent(
        config: NbsConfigurator,
        name='disk-agent',
        restart_interval=None,
        restart_flag=None,
        reserved_ports=(),
        ydb_ssl_port=None):
    exe_path = yatest_common.binary_path("cloud/blockstore/apps/disk_agent/diskagentd")

    cwd = get_unique_path_for_current_test(
        output_path=yatest_common.output_path(),
        sub_folder=f"{name}-{config.ic_port}"
    )
    ensure_path_exists(cwd)

    config_path = get_unique_path_for_current_test(
        output_path=cwd,
        sub_folder="cfg"
    )
    ensure_path_exists(config_path)

    config.install(config_path, ydb_ssl_port=ydb_ssl_port)

    commands = [exe_path] + config.params

    if restart_interval:
        commands = [
            yatest_common.binary_path(
                "cloud/storage/core/tools/testing/unstable-process/storage-unstable-process"),
            "--restart-interval", str(restart_interval),
            "--ping-port", str(config.mon_port),
            "--ping-path", "/blockstore/disk_agent",
            "--ping-success-codes", "200",
            "--ping-timeout", "2",
            "--cmdline", " ".join(commands),
        ]
        if restart_flag:
            commands += ["--allow-restart-flag", restart_flag]
        # the launcher holds the ports while the agent is down
        for port in reserved_ports:
            commands += ["--reserve-port", str(port)]

    agent = DiskAgent(
        mon_port=config.mon_port,
        server_port=config.server_port,
        commands=[commands],
        cwd=cwd,
        config_path=config_path,
    )

    agent.start()

    return agent


def start_ydb(grpc_ssl_enable=False, extra_feature_flags=()):
    ydb = Ydb.start(
        binary_path=yatest_common.binary_path("contrib/ydb/apps/ydbd/ydbd"),
        dynamic_storage_pools=[
            dict(name="dynamic_storage_pool:1", kind="hdd", pdisk_user_kind=0),
            dict(name="dynamic_storage_pool:2", kind="ssd", pdisk_user_kind=0),
        ],
        grpc_ssl_enable=grpc_ssl_enable,
        extra_feature_flags=extra_feature_flags)

    ydb.create_tenant("nbs")
    ydb.enable_custom_cms_configs()

    return ydb


def get_fqdn():
    name = socket.gethostname()
    r = socket.getaddrinfo(name, None, flags=socket.AI_CANONNAME)

    assert len(r) > 0

    _, _, _, canonname, _ = r[0]

    return canonname.lower()
