import pytest
import requests

from cloud.blockstore.public.sdk.python.client import CreateClient

from cloud.blockstore.tests.python.lib.config import NbsConfigurator
from cloud.blockstore.tests.python.lib.daemon import start_ydb, start_nbs, get_fqdn


@pytest.fixture(name='ydb')
def start_ydb_cluster():

    ydb_cluster = start_ydb()

    yield ydb_cluster

    ydb_cluster.stop()


def test_spare_node(ydb):
    nbs_configurator = NbsConfigurator(ydb)
    nbs_configurator.generate_default_nbs_configs()

    nbs_configurator.files["storage"].DisableLocalService = True
    nbs_configurator.files["storage"].KnownSpareNodes.append(get_fqdn())

    nbs = start_nbs(nbs_configurator)

    client = CreateClient(f"localhost:{nbs.port}")

    r = client.query_available_storage(["unknown"])

    assert len(r) == 0

    is_spare_node = nbs.counters.find({'sensor': 'IsSpareNode'})

    assert is_spare_node['value'] == 1

    nbs.kill()


@pytest.mark.parametrize("spare_node", [False, True], ids=["regular", "spare"])
def test_temporary_server_does_not_host_tablets(ydb, spare_node):
    nbs_configurator = NbsConfigurator(ydb)
    nbs_configurator.generate_default_nbs_configs()

    nbs_configurator.files["storage"].DisableLocalService = spare_node
    if spare_node:
        nbs_configurator.files["storage"].KnownSpareNodes.append(get_fqdn())

    nbs = start_nbs(nbs_configurator, extra_params=["--temporary-server"])

    # without the tenant pool Hive has nowhere to start a tablet on this node
    r = requests.get(
        f"http://localhost:{nbs.mon_port}/actors/tenant_pool",
        timeout=10)

    assert r.status_code == 404

    nbs.kill()
