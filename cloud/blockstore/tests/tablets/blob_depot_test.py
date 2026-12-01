import json
import logging
import re
from functools import partial
from urllib.request import urlopen

import yatest.common as yatest_common
from cloud.blockstore.tests.python.lib.nonreplicated_setup import \
    setup_nonreplicated, enable_writable_state
from contrib.ydb.core.protos.tablet_pb2 import TTabletTypes
from contrib.ydb.tests.library.clients.kikimr_http_client import DEFAULT_HIVE_ID
from contrib.ydb.tests.library.common.delayed import wait_tablets_state_by_id
from contrib.ydb.tests.library.common.types import TabletStates
from contrib.ydb.tests.library.common.wait_for import wait_for

from __tests__.test import CommonPaths, setup_kikimr, setup_nbs, \
    wait_for_dr_metrics


def tablet_node_id(mon_port, tablet_id):
    # Msgbus TabletStateRequest leaves NodeId unset. The tablet page is
    # rendered on the node that runs the tablet and prints that node id.
    url = "http://localhost:%s/tablets?TabletID=%s" % (mon_port, tablet_id)
    with urlopen(url, timeout=30) as response:
        page = response.read().decode("utf-8", "replace")
    match = re.search(r"NodeID:\s*(\d+)", page)
    assert match is not None
    return int(match.group(1))


def get_dr_node_id(kikimr_client, mon_port):
    state = kikimr_client.tablet_state(
        tablet_type=TTabletTypes.BlockStoreDiskRegistry)
    assert len(state.TabletStateInfo) == 1
    return tablet_node_id(mon_port, state.TabletStateInfo[0].TabletId)


def run_dstool(kikimr_cluster, args):
    command = [
        yatest_common.binary_path("contrib/ydb/apps/dstool/ydb-dstool"),
        "--endpoint",
        "grpc://localhost:%d" % kikimr_cluster.nodes[1].port,
    ] + args
    result = yatest_common.execute(command, check_exit_code=False)
    assert result.exit_code == 0, (
        "dstool %s exited %s\nstdout:\n%s\nstderr:\n%s" % (
            args, result.exit_code, result.std_out, result.std_err))
    return result.std_out


def dstool_group_list(kikimr_cluster, extra_args):
    stdout = run_dstool(
        kikimr_cluster,
        ["group", "list", "--format", "json"] + extra_args)
    return json.loads(stdout)


def dstool_group_decommit(kikimr_cluster, pool_name, database):
    groups = dstool_group_list(
        kikimr_cluster, ["--columns", "GroupId", "PoolName"])
    matches = [row for row in groups if row["PoolName"] == pool_name]
    assert matches, "no group in pool %s: %s" % (pool_name, groups)
    group_id = matches[0]["GroupId"]
    logging.info("decommit group %s of pool %s", group_id, pool_name)

    run_dstool(
        kikimr_cluster,
        ["group", "decommit", "--group-ids", str(group_id),
         "--database", database])
    return group_id


def virtual_group(kikimr_cluster, group_id):
    rows = dstool_group_list(
        kikimr_cluster,
        ["--virtual-groups-only", "--columns", "GroupId", "BlobDepotId",
         "VirtualGroupState", "DecommitStatus", "ErrorReason"])
    for row in rows:
        if row["GroupId"] == group_id:
            return row
    return None


def is_blob_depot_created(kikimr_cluster, group_id):
    row = virtual_group(kikimr_cluster, group_id)
    if row is None:
        return False
    if row.get("VirtualGroupState") == "CREATE_FAILED":
        assert False, "BlobDepot create failed: %s" % row.get("ErrorReason")
    return bool(row.get("BlobDepotId"))


def hive_blob_depot_boot_state(kikimr_cluster):
    # Hive fills this on the first boot attempt. A max count of 0 is not named
    # in the string: the static node is "NodesWithoutDomain" and the NBS node
    # is dropped silently, so the state stays "NodesWithoutDomain:1;".
    url = (
        "http://localhost:%s/tablets/app?TabletID=%s&page=MemStateTablets" % (
            kikimr_cluster.nodes[1].mon_port, DEFAULT_HIVE_ID))
    with urlopen(url, timeout=30) as response:
        page = response.read().decode("utf-8", "replace")
    for row in re.findall(r"<tr>(.*?)</tr>", page, re.S):
        if "data-text='BlobDepot'" not in row:
            continue
        cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
        # Tablet, ID, Generation, Node, State, VolatileState, LastAlive,
        # Restarts, BootState.
        if len(cells) > 8:
            return re.sub(r"<[^>]+>", "", cells[8]).strip()
    return None


def is_blob_depot_blocked(kikimr_cluster, group_id):
    if hive_blob_depot_boot_state(kikimr_cluster) != "NodesWithoutDomain:1;":
        return False
    row = virtual_group(kikimr_cluster, group_id)
    if row is None:
        return False
    assert row.get("DecommitStatus") == "PENDING", row
    assert not row.get("BlobDepotId"), row
    return True


def test_blob_depot_starts_on_nbs_node():
    common_paths = CommonPaths()

    kikimr_cluster, configurator = setup_kikimr(common_paths)

    # Disk Registry runs only on the NBS node in this harness. Its node id is
    # the node the BlobDepot must land on.
    setup_nonreplicated(kikimr_cluster.client, [], agent_count=0)

    nbs = setup_nbs(
        common_paths, kikimr_cluster, configurator,
        system_tablets_priority=0, allow_blob_depot_tablets=True)

    enable_writable_state(nbs.nbs_port, common_paths.nbs_client_path)
    wait_for_dr_metrics(nbs.mon_port)

    nbs_node_id = get_dr_node_id(kikimr_cluster.client, nbs.mon_port)
    logging.info("DR node id %s", nbs_node_id)

    # Pool 1 is kind hdd in the cluster and kind rot in /Root/nbs, so Hive
    # resolve rejects it. Pool 2 is ssd on both sides.
    group_id = dstool_group_decommit(
        kikimr_cluster, "dynamic_storage_pool:2", "/Root/nbs")
    assert wait_for(
        partial(is_blob_depot_created, kikimr_cluster, group_id),
        timeout_seconds=120, step_seconds=1, multiply=1), (
            "BlobDepot was not created for group %s" % group_id)
    tablet_id = virtual_group(kikimr_cluster, group_id)["BlobDepotId"]
    logging.info("BlobDepot tablet id %s", tablet_id)
    wait_tablets_state_by_id(
        kikimr_cluster.client,
        TabletStates.Active,
        tablet_ids=[tablet_id],
        timeout_seconds=120)

    state = kikimr_cluster.client.tablet_state(tablet_ids=[tablet_id])
    assert len(state.TabletStateInfo) == 1
    placed_node_id = tablet_node_id(nbs.mon_port, tablet_id)
    assert placed_node_id == nbs_node_id

    nbs.stop()
    kikimr_cluster.stop()


def test_group_decommit_stalls_when_blob_depot_not_allowed():
    common_paths = CommonPaths()

    kikimr_cluster, configurator = setup_kikimr(common_paths)

    # Bring Disk Registry up first, so the NBS node is registered in Hive
    # before the decommit. The stall is then the missing BlobDepot whitelist.
    setup_nonreplicated(kikimr_cluster.client, [], agent_count=0)

    nbs = setup_nbs(
        common_paths, kikimr_cluster, configurator,
        system_tablets_priority=0, allow_blob_depot_tablets=False)

    enable_writable_state(nbs.nbs_port, common_paths.nbs_client_path)
    wait_for_dr_metrics(nbs.mon_port)

    group_id = dstool_group_decommit(
        kikimr_cluster, "dynamic_storage_pool:2", "/Root/nbs")
    assert wait_for(
        partial(is_blob_depot_blocked, kikimr_cluster, group_id),
        timeout_seconds=30, step_seconds=1, multiply=1), (
            "Hive did not refuse BlobDepot for group %s, boot state %s" % (
                group_id, hive_blob_depot_boot_state(kikimr_cluster)))

    nbs.stop()
    kikimr_cluster.stop()
