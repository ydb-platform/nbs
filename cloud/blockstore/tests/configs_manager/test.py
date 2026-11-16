"""End-to-end Blockstore configuration tests.

Run real NBS processes to verify startup with DynamicYamlConfigurationEnabled
set to true or false, and Local/Null startup without YDB. Use real YDB processes
to check application of valid dynamic updates, rejection of invalid updates,
recovery after rejection, and removal of PrivateDatabaseConfig. Verify on the
native ICB page that changed configuration values update control defaults and
replace operator overrides, while changes to other parameters preserve them.
"""

import copy
import json
import logging
import re
import socket
import subprocess
import time

from pathlib import Path

import pytest
import requests
import yaml

import yatest.common as yatest_common
from yatest.common.network import PortManager

from google.protobuf.text_format import MessageToString, Parse

from cloud.blockstore.config.cells_pb2 import TCellsConfig
from cloud.blockstore.config.disk_pb2 import TDiskAgentConfig
from cloud.blockstore.config.volume_throttling_pb2 import TVolumeThrottlingServiceConfig
from cloud.blockstore.public.api.protos.volume_throttling_pb2 import (
    TVolumeThrottlingConfig,
    TUpdateVolumeThrottlingConfigResponse,
)
from cloud.blockstore.public.sdk.python.client import ClientError, CreateClient, EResult
import cloud.blockstore.public.sdk.python.protos as protos
from cloud.blockstore.tests.python.lib.client import NbsClient
from cloud.blockstore.tests.python.lib.config import NbsConfigurator
from cloud.blockstore.tests.python.lib.daemon import Nbs, start_nbs, start_ydb

from contrib.ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from contrib.ydb.public.api.protos.draft import ydb_dynamic_config_pb2
from contrib.ydb.core.protos.config_pb2 import TAppConfig
from contrib.ydb.core.protos.console_config_pb2 import TConfigItem
from contrib.ydb.tests.library.clients.kikimr_dynconfig_client import (
    dynconfig_client_factory,
)


DATABASE = "/Root/nbs"
SECRET = "dynamic-secret-value"


# Build main YAML from the running YDB settings for Console validation.
def make_main_config(ydb):
    config = copy.deepcopy(ydb.yaml_config)
    config["feature_flags"]["database_yaml_config_allowed"] = True
    return yaml.safe_dump({
        "metadata": {"kind": "MainConfig", "cluster": "", "version": 0},
        "config": config,
    })


def make_database_config(version, config_yaml):
    if config_yaml:
        body = "\n".join(
            f"    {line}" if line else ""
            for line in config_yaml.splitlines()
        )
        config = f"private_database_config:\n{body}"
    else:
        config = "{}"

    return f"""---
metadata:
  kind: DatabaseConfig
  database: "{DATABASE}"
  version: {version}
config:
  {config}
"""


def replace_config(ydb, config, allow_absent_database=False):
    client = dynconfig_client_factory("localhost", ydb.port)
    try:
        request = ydb_dynamic_config_pb2.ReplaceConfigRequest(
            config=config,
            allow_absent_database=allow_absent_database,
        )
        response = client.invoke(request, "ReplaceConfig")
        assert response.operation.status == StatusIds.SUCCESS
    finally:
        client.close()


def replace_database_config(ydb, version, config_yaml):
    replace_config(
        ydb,
        make_database_config(version, config_yaml),
        allow_absent_database=True,
    )


def make_nbs_config(ydb, enabled):
    config = NbsConfigurator(ydb)
    config.generate_default_nbs_configs()
    config.files["server"].ServerConfig.DynamicYamlConfigurationEnabled = enabled
    config.files["storage"].NodeType = "nbs"
    config.files["storage"].DisableLocalService = True
    return config


# Read the PrivateDatabaseConfig subscription from the dispatcher monitoring page.
def get_config_subscription(nbs):
    page = requests.get(
        f"http://localhost:{nbs.mon_port}/actors/configs_dispatcher",
        timeout=10,
    )
    page.raise_for_status()
    subscription = re.search(
        rf"- Kinds: (?:PrivateDatabaseConfigItem|{TConfigItem.PrivateDatabaseConfigItem})\n"
        r"(.*?)(?=\n- Kinds:|\nSubscribers:)",
        page.text,
        re.DOTALL,
    )
    return subscription.group(1) if subscription else None


# Wait for a new PrivateDatabaseConfig delivery and its expected acknowledgement state.
# Retry HTTP failures until the overall delivery timeout expires.
def wait_config_delivery(nbs, previous_updates=0, acknowledged=True, timeout=100):
    deadline = time.monotonic() + timeout
    subscription = None
    while time.monotonic() < deadline:
        # Retry failed monitoring requests within the original delivery deadline.
        try:
            subscription = get_config_subscription(nbs)
        except requests.exceptions.RequestException as error:
            logging.warning(
                "Failed to read PrivateDatabaseConfig subscription: %s",
                error,
            )
            time.sleep(1)
            continue

        # Wait for a new delivery with the requested acknowledgement state.
        if subscription:
            match = re.search(r"UpdatesSent: (\d+)", subscription)
            assert match is not None, f"Missing UpdatesSent in subscription: {subscription}"
            updates = int(match.group(1))
            pending = "UpdateInProcess:" in subscription
            if updates > previous_updates and pending != acknowledged:
                return updates
        time.sleep(1)
    raise AssertionError(
        "PrivateDatabaseConfig delivery did not complete; "
        f"last observed subscription: {subscription}"
    )


# Wait until ConfigsManager reports the requested number of runtime rejections.
def wait_runtime_rejection(nbs, count=1, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        log = Path(nbs.stderr_file_name).read_text()
        if log.count("Keeping the last successfully applied configuration") >= count:
            return log
        time.sleep(1)
    raise AssertionError("ConfigsManager did not report the rejected configuration")


# Wait for a new ConfigsManager message and return its observed occurrence count.
def wait_config_manager_log(nbs, message, previous_count=0, timeout=100):
    # Count only this component so bootstrap messages cannot satisfy the wait.
    def count_new_messages():
        count = sum(
            "BLOCKSTORE_CONFIGS_MANAGER" in line and message in line
            for line in Path(nbs.stderr_file_name).read_text().splitlines()
        )
        return count if count > previous_count else None

    return yatest_common.wait_for(
        count_new_messages,
        timeout=timeout,
        fail_message=f"ConfigsManager did not report a new message: {message}",
    )


# Wait until the read-only page shows the expected configuration state.
def wait_monitoring_page(nbs, predicate, timeout=100):
    url = f"http://localhost:{nbs.mon_port}/blockstore/configs_manager"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            response = requests.get(url, timeout=10)
            if response.status_code == 200 and predicate(response.text):
                return response.text
        except requests.RequestException:
            pass
        time.sleep(1)
    raise AssertionError("configs manager monitoring page did not converge")


# Extract the source and effective cells for one configuration parameter.
def get_parameter_row(page, parameter):
    match = re.search(
        rf"<tr><td(?: class='config-dynamic-deferred')?>"
        rf"{re.escape(parameter)}</td>(.*?)</tr>",
        page,
    )
    assert match is not None
    return match.group(1)


def start_dynamic_config_ydb():
    return start_ydb(
        extra_feature_flags=["database_yaml_config_allowed"],
    )


# Send an ICB request, retrying HTTP failures for up to 100 seconds.
def request_icb(nbs, method, **kwargs):
    url = f"http://localhost:{nbs.mon_port}/actors/icb"

    def send_request():
        try:
            response = requests.request(method, url, timeout=10, **kwargs)
            response.raise_for_status()
            return response
        except requests.exceptions.RequestException as error:
            logging.warning("ICB %s request to %s failed: %s", method, url, error)
            return None

    return yatest_common.wait_for(
        send_request,
        timeout=100,
        sleep_time=1,
        fail_message=f"ICB {method} request did not complete: {url}",
    )


# Read the current value and default from one row of the native ICB page.
def get_icb_values(nbs, name):
    page = request_icb(nbs, "GET")
    row = re.search(
        rf"<tr>\s*<td>BlockStore_{re.escape(name)}</td>(.*?)</tr>",
        page.text,
        re.DOTALL,
    )
    assert row is not None, f"Missing ICB control: {name}"
    cells = re.findall(r"<td>(.*?)</td>", row.group(1), re.DOTALL)
    assert len(cells) == 5, (
        f"Unexpected ICB row for {name}: {len(cells)} cells after name"
    )
    return tuple(int(re.sub(r"<[^>]+>", "", cell)) for cell in cells[1:3])


# Apply an operator override through the native ICB HTTP handler.
def set_icb_value(nbs, name, value):
    request_icb(
        nbs, "POST",
        data={f"BlockStore_{name}": value},
    )


# Verify that both bootstraps initialize Local/Null without a YDB snapshot.
@pytest.mark.parametrize("binary", [
    "server/nbsd",
    "server_lightweight/nbsd-lightweight",
])
@pytest.mark.parametrize("service", ["local", "null"])
def test_startup_without_ydb(binary, service, tmp_path):
    # Exercise the local configuration path without starting YDB.
    with PortManager() as ports:
        server_port = ports.get_port()
        mon_port = ports.get_port()
        nbs = Nbs(
            mon_port=mon_port,
            server_port=server_port,
            commands=[[
                yatest_common.binary_path(f"cloud/blockstore/apps/{binary}"),
                "--service", service,
                "--server-port", str(server_port),
                "--mon-port", str(mon_port),
            ]],
            cwd=str(tmp_path),
        )
        try:
            nbs.start()

            # Reach the listener after all early configuration consumers ran.
            yatest_common.execute([
                yatest_common.binary_path(
                    "cloud/blockstore/apps/client/blockstore-client"),
                "ping",
                "--host", "localhost",
                "--port", str(server_port),
                "--timeout", "10",
            ], timeout=30)
        finally:
            nbs.stop()


# Verify that startup applies private settings while preserving the static agent role.
@pytest.mark.parametrize("dedicated_agent", [False, True])
def test_startup_configures_disk_agent_backend_and_listener(tmp_path, dedicated_agent):
    # Provide a file device for an embedded or separately running agent.
    device_path = tmp_path / "device.data"
    with device_path.open("wb") as device:
        device.truncate(4 * 1024 * 1024)
    device_id = "private-startup-device"

    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        config = make_nbs_config(ydb, True)
        config.files["disk-agent"] = TDiskAgentConfig(
            Enabled=dedicated_agent,
            DedicatedDiskAgent=dedicated_agent,
        )

        # Request the embedded backend and a listener port through YAML.
        with PortManager() as ports:
            private_port = ports.get_port()
            assert private_port != config.server_port
            replace_config(ydb, make_main_config(ydb))
            replace_database_config(ydb, 0, yaml.safe_dump({
                "server": {"server_config": {"port": private_port}},
                "disk_agent": {
                    "enabled": True,
                    "dedicated_disk_agent": not dedicated_agent,
                    "backend": "DISK_AGENT_BACKEND_AIO",
                    "file_devices": [{
                        "path": str(device_path),
                        "block_size": 4096,
                        "device_id": device_id,
                        "serial_number": "private-startup-serial",
                        "device_model": "test-file",
                    }],
                },
            }))
            nbs = start_nbs(config)

            # Connect to the effective listener instead of the port in the file.
            yatest_common.execute([
                yatest_common.binary_path(
                    "cloud/blockstore/apps/client/blockstore-client"),
                "ping",
                "--host", "localhost",
                "--port", str(private_port),
                "--timeout", "10",
            ], timeout=30)

            # Advertise the new listener port through discovery as well.
            response = yatest_common.execute([
                yatest_common.binary_path(
                    "cloud/blockstore/apps/client/blockstore-client"),
                "discoverinstances",
                "--host", "localhost",
                "--port", str(private_port),
                "--timeout", "10",
            ], timeout=30)
            instances = response.std_out.decode().splitlines()
            assert len(instances) == 1
            assert instances[0].rsplit(":", 1)[1] == str(private_port)

            # Keep both the backend and actor absent for a dedicated agent.
            if dedicated_agent:
                assert "Disk Agent backend (" not in Path(nbs.stderr_file_name).read_text()
                page = requests.get(
                    f"http://localhost:{nbs.mon_port}/blockstore/disk_agent",
                    timeout=10,
                )
                assert page.status_code == 404
                return

            # Check the initialized device rather than only its configuration.
            def device_is_online():
                page = requests.get(
                    f"http://localhost:{nbs.mon_port}/blockstore/disk_agent",
                    timeout=10,
                )
                page.raise_for_status()
                row = re.search(
                    rf"<tr>\s*<td>{device_id}</td>(.*?)</tr>",
                    page.text,
                    re.DOTALL,
                )
                return row is not None and ">online</font>" in row.group(1)

            yatest_common.wait_for(
                device_is_online,
                timeout=30,
                fail_message="Private YAML file device did not become online",
            )
    finally:
        if nbs:
            nbs.stop()
        ydb.stop()


# Verify startup delivery, runtime publication, rejection, and reset when the
# static dispatcher allow list does not include PrivateDatabaseConfigItem.
def test_dynamic_blockstore_config_lifecycle():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # A database config is resolved together with the main YAML config.
        # Console therefore requires a non-empty main document first.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb,
            0,
            "storage_service:\n"
            "  write_blob_threshold: 200\n"
            "server:\n"
            "  server_config:\n"
            f"    node_registration_token: {SECRET}",
        )

        # Distinguish the PrivateDatabaseConfig startup seed from the static configuration.
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100
        config.files["storage"].ConfigDispatcherSettings.AllowList.Names.append(
            "NameserviceConfigItem"
        )
        config.files["log"].Entry.add(Component=b"BLOCKSTORE_CONFIGS_MANAGER", Level=6)
        nbs = start_nbs(config)

        # Observe the applied seed in the configuration retained by a startup consumer.
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>200</td>", page.text)
        log = Path(nbs.stderr_file_name).read_text()
        assert re.search(r"BLOCKSTORE_SERVER.*Received CMS configuration for YAML mode", log)
        assert re.search(r"BLOCKSTORE_SERVER.*Applied startup PrivateDatabaseConfig", log)

        # Confirm that the first delivery matches the source already applied at startup.
        updates = wait_config_delivery(nbs)
        wait_config_manager_log(
            nbs,
            "PrivateDatabaseConfig is unchanged; skipping publication",
        )
        assert get_icb_values(nbs, "WriteBlobThreshold") == (200, 200)

        # Check source columns, published startup values and secret redaction.
        page = wait_monitoring_page(
            nbs,
            lambda text: (
                "StorageService.WriteBlobThreshold</td>"
                "<td>100</td><td>200</td><td>&mdash;</td>" in text
            ),
        )
        for title in (
            "Parameter",
            "Static",
            "Dynamic<br>(startup)",
            "Dynamic<br>(runtime)",
            "ICB",
            "Effective",
        ):
            assert f"<th>{title}</th>" in page
        assert "class='config-dynamic-total'>1</span>" in page
        assert re.search(r"Last update</td><td>[^<]+, startup</td>", page)
        assert get_parameter_row(page, "StorageService.WriteBlobThreshold") == (
            "<td>100</td><td>200</td><td>&mdash;</td>"
            "<td>&mdash;</td><td>200</td>"
        )
        assert "[redacted]" in page
        assert SECRET not in page

        # Replace an operator override when the configured base changes.
        set_icb_value(nbs, "WriteBlobThreshold", 500)
        assert get_icb_values(nbs, "WriteBlobThreshold") == (500, 200)

        # Verify runtime publication when the configured allow list
        # does not include PrivateDatabaseConfigItem.
        replace_database_config(
            ydb,
            1,
            "storage_service:\n  write_blob_threshold: 300",
        )
        updates = wait_config_delivery(nbs, updates)
        applied_count = wait_config_manager_log(nbs, "Accepted PrivateDatabaseConfig")
        assert get_icb_values(nbs, "WriteBlobThreshold") == (300, 300)

        # Show the accepted runtime source and the new effective base.
        page = wait_monitoring_page(
            nbs,
            lambda text: (
                re.search(r"Last update</td><td>[^<]+, runtime(?: \(unchanged\))?</td>", text)
                and "StorageService.WriteBlobThreshold</td>"
                "<td>100</td><td>200</td><td>300</td>" in text
            ),
        )
        assert get_parameter_row(page, "StorageService.WriteBlobThreshold") == (
            "<td>100</td><td>200</td><td>300</td>"
            "<td>&mdash;</td><td>300</td>"
        )

        # Keep this override when another control's configured base changes.
        set_icb_value(nbs, "WriteBlobThreshold", 600)
        replace_database_config(
            ydb,
            2,
            "storage_service:\n  write_blob_threshold: 300\n  max_migration_io_depth: 7",
        )
        updates = wait_config_delivery(nbs, updates)
        applied_count = wait_config_manager_log(
            nbs,
            "Accepted PrivateDatabaseConfig",
            previous_count=applied_count,
        )
        assert get_icb_values(nbs, "WriteBlobThreshold") == (600, 300)
        assert get_icb_values(nbs, "MaxMigrationIoDepth") == (7, 7)

        # Reject malformed input without changing defaults or overrides.
        replace_database_config(
            ydb,
            3,
            "storage_service: invalid",
        )
        log = wait_runtime_rejection(nbs)
        updates = wait_config_delivery(nbs, updates, acknowledged=False)
        # TODO: restore after fixing startup AppCriticalEvents registration.
        # https://github.com/ydb-platform/nbs/issues/7166
        # parse_errors = nbs.counters.find({
        #     "component": "server",
        #     "sensor": "AppCriticalEvents/DynamicConfigError",
        # })
        # assert parse_errors is not None and parse_errors["value"] >= 1
        assert "Fix or roll back the cluster configuration before restarting nodes" in log
        assert "will be lost after a restart" in log
        assert get_icb_values(nbs, "WriteBlobThreshold") == (600, 300)

        # Show the rejection reason while retaining the accepted source and ICB.
        page = wait_monitoring_page(
            nbs,
            lambda text: re.search(
                r"Last update</td><td>[^<]+, runtime(?: \(unchanged\))? "
                r"<span class='config-update-rejected'>- rejected: "
                r"Failed to parse PrivateDatabaseConfig from CMS:",
                text,
            ),
        )
        assert "expected json map" in page
        assert get_parameter_row(page, "StorageService.WriteBlobThreshold") == (
            "<td>100</td><td>200</td><td>300</td><td>600</td><td>600</td>"
        )

        # Recover after an error without restarting the subscriber.
        replace_database_config(
            ydb,
            4,
            "storage_service:\n  write_blob_threshold: 400",
        )
        updates = wait_config_delivery(nbs, updates)
        wait_config_manager_log(
            nbs,
            "Accepted PrivateDatabaseConfig",
            previous_count=applied_count,
        )
        assert get_icb_values(nbs, "WriteBlobThreshold") == (400, 400)

        # Clear the rejection suffix after accepting the corrected source.
        wait_monitoring_page(
            nbs,
            lambda text: (
                re.search(r"Last update</td><td>[^<]+, runtime(?: \(unchanged\))?</td>", text)
                and "StorageService.WriteBlobThreshold</td>"
                "<td>100</td><td>200</td><td>400</td>" in text
            ),
        )

        # Remove an invalid source after another rejection.
        replace_database_config(ydb, 5, "storage_service: invalid")
        wait_runtime_rejection(nbs, count=2)
        updates = wait_config_delivery(nbs, updates, acknowledged=False)
        replace_database_config(ydb, 6, "")
        wait_config_delivery(nbs, updates)
        wait_config_manager_log(
            nbs,
            "Reset PrivateDatabaseConfig",
        )
        assert get_icb_values(nbs, "WriteBlobThreshold") == (100, 100)

        # Show source removal and the restored mutable static base.
        page = wait_monitoring_page(
            nbs,
            lambda text: (
                re.search(r"Dynamic config</td><td><span[^>]*>absent</span></td>", text)
                and "StorageService.WriteBlobThreshold</td>"
                "<td>100</td><td>200</td><td>&mdash;</td>" in text
            ),
        )
        assert get_parameter_row(page, "StorageService.WriteBlobThreshold") == (
            "<td>100</td><td>200</td><td>&mdash;</td>"
            "<td>&mdash;</td><td>100</td>"
        )
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that runtime RO changes require a node restart while RW changes and
# source removal are applied immediately through the shared controls.
def test_runtime_markers_and_node_restart():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Start with different static and private values for one RO/RW pair.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb, 0,
            "storage_service: {list_volumes_concurrency: 20, write_blob_threshold: 200}",
        )
        config = make_nbs_config(ydb, True)
        config.files["storage"].ListVolumesConcurrency = 10
        config.files["storage"].WriteBlobThreshold = 100
        nbs = start_nbs(config)
        updates = wait_config_delivery(nbs)
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>ListVolumesConcurrency</td>\s*<td>20</td>", page.text)
        assert get_icb_values(nbs, "WriteBlobThreshold") == (200, 200)

        # Accept the RW change while the running consumer retains startup RO.
        replace_database_config(
            ydb, 1,
            "storage_service: {list_volumes_concurrency: 30, write_blob_threshold: 300}",
        )
        updates = wait_config_delivery(nbs, updates)
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>ListVolumesConcurrency</td>\s*<td>20</td>", page.text)
        assert get_icb_values(nbs, "WriteBlobThreshold") == (300, 300)

        # Mark the RO change deferred to restart while preserving source values.
        page = wait_monitoring_page(
            nbs,
            lambda text: (
                "class='config-dynamic-total'>2</span>" in text
                and "deferred: 1</span>" in text
            ),
        )
        assert (
            "<td class='config-dynamic-deferred'>"
            "StorageService.ListVolumesConcurrency</td>"
        ) in page
        assert get_parameter_row(page, "StorageService.ListVolumesConcurrency") == (
            "<td>10</td><td>20</td><td>30</td>"
            "<td class='config-icb-unavailable'></td><td>20</td>"
        )

        # Start a new process from the current cluster source and accept new RO.
        nbs.stop()
        nbs = start_nbs(config)
        updates = wait_config_delivery(nbs)
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>ListVolumesConcurrency</td>\s*<td>30</td>", page.text)
        assert get_icb_values(nbs, "WriteBlobThreshold") == (300, 300)

        # Clear the deferred count once the new process accepts the source.
        wait_monitoring_page(
            nbs,
            lambda text: "class='config-dynamic-total'>2</span></td>" in text,
        )

        # Remove the source and restore RW static fallback without changing RO.
        replace_database_config(ydb, 2, "")
        wait_config_delivery(nbs, updates)
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>ListVolumesConcurrency</td>\s*<td>30</td>", page.text)
        assert get_icb_values(nbs, "WriteBlobThreshold") == (100, 100)

        # Keep the new process's startup source after removing its runtime config.
        page = wait_monitoring_page(
            nbs,
            lambda text: (
                re.search(r"Dynamic config</td><td><span[^>]*>absent</span></td>", text)
                and "StorageService.ListVolumesConcurrency</td>"
                "<td>10</td><td>30</td><td>&mdash;</td>" in text
            ),
        )
        assert get_parameter_row(page, "StorageService.ListVolumesConcurrency") == (
            "<td>10</td><td>30</td><td>&mdash;</td>"
            "<td class='config-icb-unavailable'></td><td>30</td>"
        )
        assert (
            ">StorageService</a></td><td>"
            "<span class='config-zero'>&mdash;</span> / "
            "<span class='config-dynamic-deferred'>deferred: 1</span>"
        ) in page
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that startup filters static-only overrides while applying mutable settings.
def test_static_only_fields_are_ignored_at_startup():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Mix a mutable setting with overrides of node identity and dispatcher settings.
        main_config = yaml.safe_load(make_main_config(ydb))
        main_config["config"]["log_config"]["default_level"] = 6
        replace_config(ydb, yaml.safe_dump(main_config))
        replace_database_config(
            ydb,
            0,
            "storage_service:\n"
            "  write_blob_threshold: 200\n"
            "  node_type: other\n"
            "  scheme_shard_dir: /Root/other\n"
            "  config_dispatcher_settings:\n"
            "    deny_list:\n"
            "      names: [PrivateDatabaseConfigItem]\n"
            "    additional_node_labels:\n"
            "      - key: private_label\n"
            "        value: dynamic",
        )
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100
        config.files["storage"].ConfigDispatcherSettings.AdditionalNodeLabels.add(
            Key="zone",
            Value="local",
        )
        config.files["log"].Entry.add(
            Component=b"BLOCKSTORE_CONFIGS_MANAGER",
            Level=6,
        )

        # Publish the startup PrivateDatabaseConfig and complete its first runtime delivery.
        nbs = start_nbs(config)
        wait_config_delivery(nbs)
        wait_config_manager_log(
            nbs,
            "PrivateDatabaseConfig is unchanged; skipping publication",
        )

        # Keep static node identity while applying the mutable value to a startup consumer.
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>NodeType</td>\s*<td>nbs</td>", page.text)
        assert re.search(rf"<td>SchemeShardDir</td>\s*<td>{DATABASE}</td>", page.text)
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>200</td>", page.text)

        # Keep the original labels despite the PrivateDatabaseConfig NodeType and label additions.
        page = requests.get(
            f"http://localhost:{nbs.mon_port}/actors/configs_dispatcher",
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        page.raise_for_status()
        labels = {label["name"]: label["value"] for label in page.json()["labels"]}
        assert labels == {"tenant": DATABASE, "node_type": "nbs", "zone": "local"}
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that absent and empty PrivateDatabaseConfig preserve static startup values.
@pytest.mark.parametrize("config_yaml", ["", "{}"], ids=["absent", "empty"])
def test_startup_without_overrides(config_yaml):
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Supply either an absent or a valid empty PrivateDatabaseConfig.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(ydb, 0, config_yaml)
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100

        # Preserve the static value without reporting a rejected startup source.
        nbs = start_nbs(config)
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>100</td>", page.text)
        log = Path(nbs.stderr_file_name).read_text()
        assert "Starting without dynamic PrivateDatabaseConfig" not in log
        assert "No startup PrivateDatabaseConfig applied; using configuration after CMS" in log
        updates = wait_config_delivery(nbs)

        # Accept a later PrivateDatabaseConfig through the already registered subscriber.
        replace_database_config(
            ydb,
            1,
            "storage_service:\n  write_blob_threshold: 300",
        )
        wait_config_delivery(nbs, updates)
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that invalid PrivateDatabaseConfig YAML preserves startup settings and allows recovery.
def test_invalid_config_is_skipped_at_startup():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Reject the complete private source despite its valid storage section.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb,
            0,
            "storage_service:\n  write_blob_threshold: 200\n"
            "server: private-secret-value",
        )
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100

        # Start without any PrivateDatabaseConfig values and keep static settings.
        nbs = start_nbs(config)
        initial_pid = nbs.pid
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>100</td>", page.text)
        log = Path(nbs.stderr_file_name).read_text()
        assert "CRITICAL_EVENT:AppCriticalEvents/GetConfigsFromCmsYamlParseError" in log
        assert "Starting without dynamic PrivateDatabaseConfig" in log
        assert "expected json map" in log

        # Keep the invalid runtime delivery rejected rather than accepting removal.
        wait_runtime_rejection(nbs)
        updates = wait_config_delivery(nbs, acknowledged=False)

        # Accept the corrected source in the same process.
        replace_database_config(
            ydb,
            1,
            "storage_service:\n  write_blob_threshold: 300",
        )
        wait_config_delivery(nbs, updates)
        assert nbs.pid == initial_pid
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify the static mode and RDMA rebuild when CMS preserves or removes legacy fields.
@pytest.mark.parametrize("remove_rdma_config", [False, True], ids=["rdma_unchanged", "rdma_removed"])
def test_disabled_feature_does_not_start_configs_manager(remove_rdma_config):
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Supply the opposite flag through the PROTO ServerAppConfig in CMS.
        config = make_nbs_config(ydb, False)
        config.files["storage"].ConfigsDispatcherServiceEnabled = True
        config.files["server"].ServerConfig.RdmaClientEnabled = True
        config.files["server"].ServerConfig.RdmaClientConfig.QueueSize = 128
        config.files["server"].ServerConfig.UseFakeRdmaClient = True
        cms_server = copy.deepcopy(config.files["server"])
        cms_server.ServerConfig.DynamicYamlConfigurationEnabled = True
        if remove_rdma_config:
            cms_server.ServerConfig.ClearField("RdmaClientEnabled")
            cms_server.ServerConfig.ClearField("RdmaClientConfig")
        cms_config = TAppConfig()
        named_config = cms_config.NamedConfigs.add()
        named_config.Name = "Cloud.NBS.ServerAppConfig"
        named_config.Config = MessageToString(cms_server).encode()
        ydb.client.add_config_item(cms_config)

        # Start with the static mode even after ServerConfig is replaced by CMS.
        nbs = start_nbs(config)
        assert get_config_subscription(nbs) is None

        # Build the static RDMA source before CMS and report only an actual change.
        log = Path(nbs.stderr_file_name).read_text()
        assert log.index("Static RDMA config initialized from legacy fields") < log.index("CMS configs initialized")
        updated = "RDMA config updated from legacy fields after applying CMS configs"
        assert log.count(updated) == int(remove_rdma_config)
        assert ("Fake RDMA client initialized" in log) == (not remove_rdma_config)
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Wait for the mounted partition to enforce or remove the two-block range limit.
def wait_volume_range(client, disk_id, session_id, allowed, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            blocks = client.read_blocks(disk_id, 0, 2, "", session_id)
            if allowed:
                return blocks
        except ClientError as error:
            if error.code != EResult.E_ARGUMENT.value:
                raise
            if not allowed:
                return None
        time.sleep(0.1)
    raise AssertionError(
        f"Volume {disk_id} did not apply the range limit: allowed={allowed}"
    )


# Verify Console delivery, per-volume masking, RO filtering and source removal
# through I/O on sessions mounted before the dynamic update.
def test_dynamic_storage_config_reaches_running_volumes():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Start with one representative RW limit and one RO compressor setting.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb, 0,
            "storage_service:\n  max_read_write_range_size: 16384",
        )
        config = make_nbs_config(ydb, True)
        config.files["storage"].DisableLocalService = False
        config.files["storage"].MaxReadWriteRangeSize = 16384
        config.files["storage"].BlobCompressionCodec = "lz4"
        nbs = start_nbs(config)
        updates = wait_config_delivery(nbs)
        actions = NbsClient(nbs.port)

        with CreateClient(f"localhost:{nbs.port}", request_timeout=10) as client:
            # Keep both Volumes mounted; mask the RW limit on the second disk.
            sessions = {}
            for disk_id in ("dynamic-volume", "patched-volume"):
                client.create_volume(
                    disk_id, 4096, 1024,
                    storage_media_kind=protos.STORAGE_MEDIA_SSD,
                )
                if disk_id == "patched-volume":
                    actions.execute_action("changestorageconfig", {
                        "DiskId": disk_id,
                        "StorageConfig": {"MaxReadWriteRangeSize": 8192},
                    })
                sessions[disk_id] = client.mount_volume(
                    disk_id, ""
                )["SessionInfo"].session_id
                client.write_blocks(
                    disk_id, 0, [b"x" * 4096] * 2, sessions[disk_id]
                )
                assert b"".join(
                    client.read_blocks(disk_id, 0, 2, "", sessions[disk_id])
                ) == b"x" * 8192

            # Change the live range limit and attempt a forbidden RO update.
            replace_database_config(
                ydb, 1,
                "storage_service:\n"
                "  max_read_write_range_size: 4096\n"
                "  blob_compression_codec: zstd",
            )
            updates = wait_config_delivery(nbs, updates)
            wait_volume_range(
                client, "dynamic-volume", sessions["dynamic-volume"], False
            )
            assert b"".join(wait_volume_range(
                client, "patched-volume", sessions["patched-volume"], True
            )) == b"x" * 8192
            storage_config = json.loads(actions.execute_action(
                "getstorageconfig", {"DiskId": "dynamic-volume"}
            ))
            assert int(storage_config["MaxReadWriteRangeSize"]) == 4096
            assert storage_config["BlobCompressionCodec"] == "lz4"

            # Remove the dynamic source without unmounting either disk.
            replace_database_config(ydb, 2, "")
            wait_config_delivery(nbs, updates)
            for disk_id, session_id in sessions.items():
                assert b"".join(wait_volume_range(
                    client, disk_id, session_id, True
                )) == b"x" * 8192
            patched_config = json.loads(actions.execute_action(
                "getstorageconfig", {"DiskId": "patched-volume"}
            ))
            assert int(patched_config["MaxReadWriteRangeSize"]) == 8192
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Execute a real protobuf CLI request and decode its response.
def execute_proto(nbs, tmp_path, command, request, response):
    request_path = tmp_path / f"{command}.txt"
    request_path.write_text(MessageToString(request))
    result = yatest_common.execute([
        yatest_common.binary_path("cloud/blockstore/apps/client/blockstore-client"),
        command, "--host", "localhost", "--port", str(nbs.port),
        "--timeout", "10", "--proto", "--input", str(request_path),
    ], timeout=30)
    Parse(result.std_out, response)
    assert response.Error.Code == 0, response.Error
    return response


# Wait for the actual Volume profile rather than only ConfigsManager publication.
def wait_volume_throttling(nbs, tmp_path, disk_id, bandwidth, coefficient, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = execute_proto(
            nbs, tmp_path, "statvolume", protos.TStatVolumeRequest(DiskId=disk_id),
            protos.TStatVolumeResponse(),
        )
        info = response.VolatileThrottlingInfo
        if info.ActualPerformanceProfile.MaxReadBandwidth == bandwidth:
            if coefficient is None:
                assert info.AppliedRule.WhichOneof("Selector") is None
            else:
                assert info.AppliedRule.Coefficients.MaxReadBandwidth == coefficient
            return
        time.sleep(1)
    raise AssertionError(f"Volume {disk_id} did not apply throttling: {info}")


# Verify that disabling dynamic YAML leaves Volume startup and I/O operational.
def test_volume_with_dynamic_configuration_disabled(tmp_path):
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Publish a conflicting YAML value while keeping the startup gate off.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb, 0,
            "storage_service:\n  send_error_on_add_client_conflict: true",
        )
        config = make_nbs_config(ydb, False)
        config.files["storage"].DisableLocalService = False
        config.files["storage"].ConfigsDispatcherServiceEnabled = True
        config.files["storage"].SendErrorOnAddClientConflict = False
        nbs = start_nbs(config)

        # Create and boot a real Volume without a ConfigsManager response.
        client = NbsClient(nbs.port)
        disk_id = "static-dynamic-config-volume"
        client.create_volume(disk_id, "ssd", 1024)
        storage_config = json.loads(
            client.execute_action("getstorageconfig", {"DiskId": disk_id})
        )
        assert not storage_config.get("SendErrorOnAddClientConflict", False)
        assert get_config_subscription(nbs) is None

        # Complete real writes and reads through the mounted Volume.
        content = b"x" * 4096
        input_path = tmp_path / "input"
        output_path = tmp_path / "output"
        input_path.write_bytes(content)
        client.write_blocks(disk_id, 0, str(input_path))
        client.read_blocks(disk_id, 0, 1, str(output_path))
        assert output_path.read_bytes() == content
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify ICB reset, preservation and removal through a continuously mounted Volume.
def test_dynamic_storage_config_and_icb_reach_running_volume():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Start with a dynamic range limit below the static limit.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(
            ydb, 0,
            "storage_service:\n  max_read_write_range_size: 8192",
        )
        config = make_nbs_config(ydb, True)
        config.files["storage"].DisableLocalService = False
        config.files["storage"].MaxReadWriteRangeSize = 16384
        config.files["storage"].MaxMigrationIoDepth = 1
        nbs = start_nbs(config)
        updates = wait_config_delivery(nbs)
        actions = NbsClient(nbs.port)

        # Keep one session open across all configuration changes.
        with CreateClient(f"localhost:{nbs.port}", request_timeout=10) as client:
            disk_id = "dynamic-icb-volume"
            client.create_volume(
                disk_id, 4096, 1024,
                storage_media_kind=protos.STORAGE_MEDIA_SSD,
            )
            session_id = client.mount_volume(disk_id, "")["SessionInfo"].session_id
            client.write_blocks(disk_id, 0, [b"x" * 4096] * 2, session_id)

            # Check ICB state, wait for the Volume configuration, and verify two-block reads.
            def check_volume(expected_limit, expected_default, expected_io_depth):
                expected_config = {
                    "MaxReadWriteRangeSize": expected_limit,
                    "MaxMigrationIoDepth": expected_io_depth,
                }

                def config_matches():
                    storage_config = json.loads(actions.execute_action(
                        "getstorageconfig", {"DiskId": disk_id}, timeout_sec=30
                    ))
                    return all(
                        int(storage_config[name]) == value
                        for name, value in expected_config.items()
                    )

                yatest_common.wait_for(
                    config_matches,
                    timeout=120,
                    fail_message=f"Volume {disk_id} did not apply {expected_config}",
                )
                assert get_icb_values(nbs, "MaxReadWriteRangeSize") == (
                    expected_limit, expected_default
                )
                allowed = expected_limit >= 8192
                blocks = wait_volume_range(client, disk_id, session_id, allowed)
                if allowed:
                    assert b"".join(blocks) == b"x" * 8192

            check_volume(8192, 8192, 1)

            # Apply an ICB override without changing the configured default.
            set_icb_value(nbs, "MaxReadWriteRangeSize", 4096)
            check_volume(4096, 8192, 1)

            # Change the configured default to the override value and verify the override is cleared.
            replace_database_config(
                ydb, 1,
                "storage_service:\n  max_read_write_range_size: 4096",
            )
            updates = wait_config_delivery(nbs, updates)
            check_volume(4096, 4096, 1)

            # Change another field and verify its delivery before checking the preserved override.
            set_icb_value(nbs, "MaxReadWriteRangeSize", 8192)
            check_volume(8192, 4096, 1)

            replace_database_config(
                ydb, 2,
                "storage_service:\n"
                "  max_read_write_range_size: 4096\n"
                "  max_migration_io_depth: 7",
            )
            updates = wait_config_delivery(nbs, updates)
            check_volume(8192, 4096, 7)

            # Clear the override and verify the current dynamic limit.
            set_icb_value(nbs, "MaxReadWriteRangeSize", 4096)
            check_volume(4096, 4096, 7)

            # Remove the dynamic source and restore the static limit.
            replace_database_config(ydb, 3, "")
            wait_config_delivery(nbs, updates)
            check_volume(16384, 16384, 1)
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that temporary startup applies common YDB sections but ignores private YAML.
@pytest.mark.parametrize("invalid_private_config", [False, True], ids=["valid", "invalid"])
def test_temporary_server_skips_private_config(tmp_path, invalid_private_config):
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Distinguish common CMS, legacy NamedConfigs, and private YAML sources.
        replace_config(ydb, make_main_config(ydb))
        cms_config = TAppConfig()
        named = cms_config.NamedConfigs.add()
        named.Name = "Cloud.NBS.StorageServiceConfig"
        named.Config = b"WriteBlobThreshold: 300"
        ydb.client.add_config_item(cms_config)
        private_config = "storage_service: invalid" if invalid_private_config else yaml.safe_dump({
            "storage_service": {
                "write_blob_threshold": 200,
                "remote_mount_only": False,
                "disable_manually_preempted_volumes_tracking": False,
            },
            "server": {"server_config": {"port": 0}},
        })
        replace_database_config(ydb, 0, private_config)

        # Use a local nameservice marker that must be replaced by the CMS config.
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100
        config.files["naming"] = copy.deepcopy(ydb.names_txt)
        config.files["naming"].ClusterUUID = "temporary-local-nameservice"
        config_path = tmp_path / "cfg"
        config_path.mkdir()
        config.install(str(config_path))
        nbs = Nbs(
            mon_port=config.mon_port,
            server_port=config.server_port,
            commands=[[
                yatest_common.binary_path("cloud/blockstore/apps/server/nbsd"),
                *config.params,
                "--temporary-server",
                "--server-port", str(config.server_port),
            ]],
            cwd=str(tmp_path),
        )
        nbs.start()

        # Preserve temporary restrictions and local NBS values without PROTO fallback.
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>100</td>", page.text)
        assert re.search(r"<td>RemoteMountOnly</td>\s*<td>(1|true)</td>", page.text)
        assert re.search(
            r"<td>DisableManuallyPreemptedVolumesTracking</td>\s*<td>(1|true)</td>",
            page.text,
        )
        yatest_common.execute([
            yatest_common.binary_path("cloud/blockstore/apps/client/blockstore-client"),
            "ping", "--host", "localhost", "--port", str(config.server_port),
            "--timeout", "10",
        ], timeout=30)

        # Check the actual startup AppConfig, independently of later CMS deliveries.
        page = requests.get(f"http://localhost:{nbs.mon_port}/actors/configs_dispatcher", timeout=10)
        page.raise_for_status()
        startup_config = page.text.split("id='effective-startup-config'", 1)[1]
        startup_config = startup_config.split("data-target='#effective-dynamic-config'", 1)[0]
        assert "NameserviceConfig" in startup_config
        assert "temporary-local-nameservice" not in startup_config
        assert get_config_subscription(nbs) is None
        log = Path(nbs.stderr_file_name).read_text()
        assert "Received CMS configuration for YAML mode; PrivateDatabaseConfig: no" in log
        assert "GetConfigsFromCmsYamlParseError" not in log
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


@pytest.mark.parametrize("temporary", [False, True], ids=["regular", "temporary"])
def test_startup_with_occupied_icv2_port(tmp_path, temporary):
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            address, port = listener.getsockname()

            config = make_nbs_config(ydb, False)
            config.files["cells"] = TCellsConfig(
                CellsEnabled=True,
                IcV2=dict(Enabled=True, ListenAddress=address, Port=port),
            )
            config_path = tmp_path / "cfg"
            config_path.mkdir()
            config.install(str(config_path))
            command = [
                yatest_common.binary_path("cloud/blockstore/apps/server/nbsd"),
                *config.params,
                "--server-port", str(config.server_port),
            ]
            if not temporary:
                result = subprocess.run(command, cwd=tmp_path, capture_output=True, timeout=60)
                assert result.returncode != 0
                log = result.stderr.decode(errors="replace")
                assert "IC V2 initialization failed" in log
                assert f"bind to address {address} port {port}: Address already in use" in log
                return

            command.append("--temporary-server")
            nbs = Nbs(
                mon_port=config.mon_port,
                server_port=config.server_port,
                commands=[command],
                cwd=str(tmp_path),
            )
            nbs.start()
            yatest_common.execute([
                yatest_common.binary_path("cloud/blockstore/apps/client/blockstore-client"),
                "ping", "--host", "localhost", "--port", str(config.server_port),
                "--timeout", "10",
            ], timeout=30)

            log = Path(nbs.stderr_file_name).read_text()
            assert "IC V2 initialization failed" not in log
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that VolumeThrottling CLI rules override static and dynamic rules,
# and clearing CLI rules restores service rules without remounting the Volume.
@pytest.mark.parametrize("dynamic_enabled", [False, True])
def test_volume_throttling_sources(tmp_path, dynamic_enabled):
    ydb = start_dynamic_config_ydb()
    nbs = None
    disk_id = "throttled-volume"
    try:
        # Start NBS with a static throttling rule and the manager enabled.
        replace_config(ydb, make_main_config(ydb))
        config = make_nbs_config(ydb, dynamic_enabled)
        config.files["storage"].DisableLocalService = False
        config.files["storage"].VolumeThrottlingManagerEnabled = True
        config.files["storage"].VolumeThrottlingManagerNotificationPeriodSeconds = 1000
        static = TVolumeThrottlingServiceConfig()
        rule = static.Rules.add()
        rule.Filter.CloudIds.extend(["throttled-cloud", "other-cloud"])
        rule.Coefficients.MaxReadBandwidth = 0.5
        config.files["volume-throttling"] = static
        nbs = start_nbs(config)
        updates = wait_config_delivery(nbs) if dynamic_enabled else 0

        with CreateClient(f"localhost:{nbs.port}", request_timeout=10) as client:
            # Mount the Volume, write data, and check that the static rule applies.
            execute_proto(
                nbs, tmp_path, "createvolume", protos.TCreateVolumeRequest(
                    DiskId=disk_id, BlockSize=4096, BlocksCount=1024,
                    StorageMediaKind=protos.STORAGE_MEDIA_SSD,
                    CloudId="throttled-cloud",
                    PerformanceProfile=protos.TVolumePerformanceProfile(
                        ThrottlingEnabled=True,
                        MaxReadBandwidth=8 * 1024 * 1024, MaxReadIops=1000,
                        MaxWriteBandwidth=8 * 1024 * 1024, MaxWriteIops=1000,
                    ),
                ), protos.TCreateVolumeResponse(),
            )
            session = client.mount_volume(disk_id, "")["SessionInfo"].session_id
            client.write_blocks(disk_id, 0, [b"x" * 4096], session)
            original = client.stat_volume(disk_id)["Volume"].PerformanceProfile.MaxReadBandwidth
            assert original > 0
            wait_volume_throttling(nbs, tmp_path, disk_id, int(original * 0.5), 0.5)

            # Apply CLI rules and check that they override the static rule.
            manual = TVolumeThrottlingConfig(Version=1)
            manual_rule = manual.Rules.add()
            manual_rule.Disks.DiskIds.append(disk_id)
            manual_rule.Coefficients.MaxReadBandwidth = 0.25
            execute_proto(
                nbs, tmp_path, "updatevolumethrottlingconfig", manual,
                TUpdateVolumeThrottlingConfigResponse(),
            )
            wait_volume_throttling(nbs, tmp_path, disk_id, int(original * 0.25), 0.25)

            if dynamic_enabled:
                # Update service rules and check that the CLI rule still applies.
                replace_database_config(ydb, 0, yaml.safe_dump({
                    "volume_throttling": {"rules": [{
                        "filter": {"cloud_ids": ["throttled-cloud"]},
                        "coefficients": {"max_read_bandwidth": 0.125},
                    }]},
                }))
                updates = wait_config_delivery(nbs, updates)
                wait_volume_throttling(nbs, tmp_path, disk_id, int(original * 0.25), 0.25)

            # Clear CLI rules and check that the latest service rules apply.
            execute_proto(
                nbs, tmp_path, "updatevolumethrottlingconfig",
                TVolumeThrottlingConfig(Version=2),
                TUpdateVolumeThrottlingConfigResponse(),
            )
            base_coefficient = 0.125 if dynamic_enabled else 0.5
            wait_volume_throttling(
                nbs, tmp_path, disk_id, int(original * base_coefficient), base_coefficient,
            )

            if dynamic_enabled:
                # Check that absent and empty dynamic rules both use the static rule.
                replace_database_config(ydb, 1, "")
                updates = wait_config_delivery(nbs, updates)
                wait_volume_throttling(nbs, tmp_path, disk_id, int(original * 0.5), 0.5)
                replace_database_config(ydb, 2, "volume_throttling: {rules: []}")
                updates = wait_config_delivery(nbs, updates)
                wait_volume_throttling(nbs, tmp_path, disk_id, int(original * 0.5), 0.5)

                # Remove the static rule using its selector without Coefficients.
                replace_database_config(ydb, 3, yaml.safe_dump({
                    "volume_throttling": {"rules": [{
                        "filter": {"cloud_ids": ["other-cloud", "throttled-cloud"]},
                    }]},
                }))
                wait_config_delivery(nbs, updates)
                wait_volume_throttling(nbs, tmp_path, disk_id, original, None)

            # Read the original data through the session mounted before the updates.
            assert b"".join(client.read_blocks(disk_id, 0, 1, "", session)) == b"x" * 4096
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()


# Verify that invalid startup VolumeThrottling falls back to static rules while
# unrelated dynamic settings reach startup consumers and rejection is reported.
def test_invalid_volume_throttling_section_at_startup():
    ydb = start_dynamic_config_ydb()
    nbs = None
    try:
        # Supply an invalid throttling coefficient beside a valid storage value.
        replace_config(ydb, make_main_config(ydb))
        replace_database_config(ydb, 0, yaml.safe_dump({
            "storage_service": {"write_blob_threshold": 200},
            "volume_throttling": {"rules": [{
                "filter": {},
                "coefficients": {"max_read_bandwidth": 2},
            }]},
        }))
        config = make_nbs_config(ydb, True)
        config.files["storage"].WriteBlobThreshold = 100
        static = TVolumeThrottlingServiceConfig()
        rule = static.Rules.add()
        rule.Filter.SetInParent()
        rule.Coefficients.MaxReadBandwidth = 0.5
        config.files["volume-throttling"] = static
        nbs = start_nbs(config)

        # Observe bootstrap's accepted storage value rather than a runtime update.
        page = requests.get(f"http://localhost:{nbs.mon_port}/blockstore/service", timeout=10)
        page.raise_for_status()
        assert re.search(r"<td>WriteBlobThreshold</td>\s*<td>200</td>", page.text)
        log = Path(nbs.stderr_file_name).read_text()
        assert "CRITICAL_EVENT:AppCriticalEvents/DynamicConfigError" in log
        assert "Using static configuration for section VolumeThrottling" in log
        assert "VolumeThrottling.Rules[0].Coefficients.MaxReadBandwidth = 2" in log

        # Retain static throttling through the first dynamic delivery and ACK it.
        wait_config_delivery(nbs)
        parameter = "VolumeThrottling.Rules[0].Coefficients.MaxReadBandwidth"
        page = wait_monitoring_page(nbs, lambda text: "startup (partially applied)" in text)
        assert get_parameter_row(page, parameter) == (
            "<td>0.5</td><td>&mdash;</td><td>&mdash;</td>"
            "<td>0.5</td>"
        )
    finally:
        if nbs:
            nbs.kill()
        ydb.stop()
