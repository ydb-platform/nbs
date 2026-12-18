import requests
import time

from cloud.filestore.config.server_pb2 import TServerAppConfig
from cloud.filestore.config.storage_pb2 import TStorageConfig
from cloud.filestore.tests.python.lib.common import wait_for
from cloud.filestore.tests.python.lib.server import FilestoreServer, wait_for_filestore_server
from cloud.filestore.tests.python.lib.server import wait_for_filestore_vhost
from cloud.filestore.tests.python.lib.daemon_config import FilestoreServerConfigGenerator
from cloud.filestore.tests.python.lib.daemon_config import FilestoreVhostConfigGenerator
from cloud.storage.core.tests.ydb import Ydb, ydb_binary_path

from contrib.ydb.core.protos import config_pb2
from contrib.ydb.core.protos.config_pb2 import TLogConfig


import yatest.common as yatest_common


kikimr_binary_path = ydb_binary_path()


def setup_kikimr():
    return Ydb.start(binary_path=kikimr_binary_path)


def setup_filestore(ydb, binary_path, configurator_type):
    storage_config = TStorageConfig()
    storage_config.ConfigsDispatcherServiceEnabled = True
    storage_config.ConfigDispatcherSettings.AllowList.Names.append('NameserviceConfigItem')

    domain = ydb.domains_txt.Domain[0].Name

    return configurator_type(
        binary_path=binary_path,
        app_config=TServerAppConfig(),
        service_type="kikimr",
        verbose=True,
        kikimr_port=ydb.port,
        domain=domain,
        storage_config=storage_config,
    )


def check_configs(mon_port, ydb):
    def query_monitoring(url, text):
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        return r.text.find(text) != -1

    logger_url = f'http://localhost:{mon_port}/actors/logger?c=2049'

    def check_initial_sampling_rate():
        try:
            response = requests.get(logger_url, timeout=2)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            return False

        # The startup listener returns 404 for actor pages.
        if response.status_code == 404:
            return False
        response.raise_for_status()
        assert 'Sampling rate: 0' in response.text
        return True

    assert wait_for(
        check_initial_sampling_rate, timeout_seconds=10, multiply=1
    ), f'{logger_url} did not become ready'

    app_config = config_pb2.TAppConfig()

    # add new log entry
    component_to_test = 'NFS_SERVER'.encode()
    app_config = config_pb2.TAppConfig()
    log_config = TLogConfig()
    entry = log_config.Entry.add()
    entry.Component = component_to_test
    entry.SamplingRate = 1000
    app_config.LogConfig.MergeFrom(log_config)
    ydb.client.add_config_item(app_config)

    # add new static node
    app_config = config_pb2.TAppConfig()
    naming_config = ydb.names_txt
    node = naming_config.Node.add(
        NodeId=2,
        Address='::1',
        Port=65535,
        Host='somewhere',
    )
    node.Location.DataCenter = 'xyz'
    node.Location.Rack = 'somewhere'
    app_config.NameserviceConfig.MergeFrom(naming_config)
    ydb.client.add_config_item(app_config)

    # wait for nameservice config update
    while True:
        if query_monitoring(f'http://localhost:{mon_port}/actors/dnameserver', 'somewhere'):
            break
        else:
            time.sleep(10)

    # check that logging config was not changed
    result = query_monitoring(
        f'http://localhost:{mon_port}/actors/logger?c=2049',
        'Sampling rate: 0')

    return result


def setup_and_run_test(filestore_binary_path, filestore_config_generator, wait_filestore_process):
    ydb = setup_kikimr()

    filestore_configurator = setup_filestore(
        ydb,
        filestore_binary_path,
        filestore_config_generator)
    filestore_configurator.generate_configs(
        ydb.domains_txt,
        ydb.names_txt)

    filestore_process = FilestoreServer(
        configurator=filestore_configurator,
        kikimr_binary_path=kikimr_binary_path,
        dynamic_storage_pools=ydb.dynamic_storage_pools,
    )
    filestore_process.start()

    try:
        wait_filestore_process(filestore_process, filestore_configurator.port)
    except RuntimeError:
        return False

    result = check_configs(filestore_configurator.mon_port, ydb)

    filestore_process.stop()
    ydb.stop()

    return result


def test_server():
    filestore_binary_path = yatest_common.binary_path("cloud/filestore/apps/server/filestore-server")
    assert setup_and_run_test(filestore_binary_path, FilestoreServerConfigGenerator, wait_for_filestore_server)


def test_vhost():
    filestore_binary_path = yatest_common.binary_path("cloud/filestore/apps/vhost/filestore-vhost")
    assert setup_and_run_test(filestore_binary_path, FilestoreVhostConfigGenerator, wait_for_filestore_vhost)
