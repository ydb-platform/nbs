import json
import re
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


def _get_counters(mon_port):
    url = f"http://localhost:{mon_port}/counters/counters=blockstore/json"
    r = requests.get(url, timeout=10)
    r.raise_for_status()

    return _Counters(r.json())


# Wait for an exact count of 'sensor' critical events in a log file.
# If 'mon_port' is not None, first check the 'sensor' presence in server counters.
# Return as soon as the count matches, including zero; fail on extra events
# or 'sensor' absence.
def wait_for_critical_event_count(
        log_file, mon_port, sensor, expected_count, timeout=100):

    # Reject unknown sensor names before accepting a zero event count.
    if mon_port is not None:
        counters = _get_counters(mon_port)
        assert counters.find({'sensor': sensor}) is not None, \
            f"Critical event counter is missing: {sensor} (port {mon_port})"

    deadline = time.monotonic() + timeout

    # Match the complete sensor name, including events without a message.
    pattern = re.compile(rf"CRITICAL_EVENT:{re.escape(sensor)}(?=[:\s]|$)")
    while True:
        with open(log_file) as log:
            count = sum(pattern.search(line) is not None for line in log)
        if count == expected_count:
            return count
        if count > expected_count or time.monotonic() >= deadline:
            break
        time.sleep(1)
    raise AssertionError(
        f"Critical event {sensor} in {log_file}: "
        f"expected {expected_count} records, found {count}"
    )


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
        return _get_counters(self.mon_port)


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
        return _get_counters(self.mon_port)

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
    exe_path = yatest_common.binary_path("cloud/blockstore/apps/server/nbsd")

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


def start_disk_agent(config: NbsConfigurator, name='disk-agent'):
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

    config.install(config_path)

    commands = [exe_path] + config.params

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
