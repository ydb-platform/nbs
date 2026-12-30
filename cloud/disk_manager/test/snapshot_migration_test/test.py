import collections
import dataclasses
import hashlib
import json
import logging
import re
import subprocess
import http.client
import time
import urllib.parse
import zlib

from pathlib import Path
from typing import NamedTuple

import pytest

import contrib.ydb.tests.library.common.yatest_common as yatest_common

from contrib.ydb.tests.library.harness.kikimr_runner import get_unique_path_for_current_test, ensure_path_exists

from cloud.disk_manager.test.recipe.common import get_ydb_binary_path
from cloud.disk_manager.test.recipe.disk_manager_launcher import DiskManagerLauncher
from cloud.disk_manager.test.recipe.metadata_service_launcher import MetadataServiceLauncher
from cloud.disk_manager.test.recipe.nbs_launcher import NbsLauncher
from cloud.disk_manager.test.recipe.s3_launcher import S3Launcher
from cloud.disk_manager.test.recipe.ydb_launcher import YDBLauncher


_logger = logging.getLogger(__file__)

_SNAPSHOT_STATUS_CREATING = 0
_SNAPSHOT_STATUS_READY = 1
_SNAPSHOT_STATUS_DELETING = 2

_CHUNK_SIZE = 4 * 1024 * 1024


def compute_checksum(file_path: str) -> str:
    hash_sha256 = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            hash_sha256.update(chunk)
    return hash_sha256.hexdigest()


class _MigrationTestSetup:

    class _Disk(NamedTuple):
        block_size: int
        blocks_count: int
        id: str

    def __init__(
        self,
        use_s3_as_src: bool,
        use_s3_as_dst: bool,
        migrating_snapshots_inflight_limit: int,
        with_nemesis: bool = False,
    ):
        self.use_s3_as_src = use_s3_as_src
        self.use_s3_as_dst = use_s3_as_dst

        certs_dir = Path(yatest_common.source_path("cloud/blockstore/tests/certs"))
        self._root_certs_file = certs_dir / "server.crt"
        _logger.info(certs_dir.exists())
        self._cert_file = certs_dir / "server.crt"
        _logger.info(self._cert_file.exists())
        self._cert_key_file = certs_dir / "server.key"
        _logger.info(self._cert_key_file.exists())

        ydb_binary_path = get_ydb_binary_path()
        nbs_binary_path = yatest_common.binary_path("cloud/blockstore/apps/server/nbsd")
        disk_agent_binary_path = yatest_common.binary_path("cloud/blockstore/apps/disk_agent/diskagentd")
        self.disk_manager_binary_path = yatest_common.binary_path("cloud/disk_manager/cmd/disk-manager/disk-manager")
        self.blockstore_client_binary_path = yatest_common.binary_path("cloud/blockstore/apps/client/blockstore-client")
        self.disk_manager_admin_binary_path = yatest_common.binary_path("cloud/disk_manager/cmd/disk-manager-admin/disk-manager-admin")

        self.database = "/Root"
        self.ydb = YDBLauncher(ydb_binary_path=ydb_binary_path)
        self.ydb.start()
        self.secondary_ydb = YDBLauncher(ydb_binary_path=ydb_binary_path)
        self.secondary_ydb.start()
        self.nbs = NbsLauncher(
            self.ydb.port,
            self.ydb.domains_txt,
            self.ydb.dynamic_storage_pools,
            str(self._root_certs_file),
            str(self._cert_file),
            str(self._cert_key_file),
            ydb_binary_path=ydb_binary_path,
            nbs_binary_path=nbs_binary_path,
            disk_agent_binary_path=disk_agent_binary_path,
            ydb_client=self.ydb.client,
            disk_agent_count=1)
        self.nbs.start()

        self.metadata_service = MetadataServiceLauncher()
        self.metadata_service.start()
        self.base_disk_id_prefix = "base-"

        self.src_s3 = None
        self.dst_s3 = None
        self.s3_credentials_file = None

        if self.use_s3_as_src or self.use_s3_as_dst:
            working_dir = Path(get_unique_path_for_current_test(
                output_path=yatest_common.output_path(),
                sub_folder=""
            ))
            working_dir.mkdir(parents=True, exist_ok=True)
            self.s3_credentials_file = (working_dir / 's3_credentials.json')
            self.s3_credentials_file.write_text(json.dumps({"id": "test", "secret": "test"}))

        if self.use_s3_as_src:
            self.src_s3 = S3Launcher()
            self.src_s3.start()

        if self.use_s3_as_dst:
            self.dst_s3 = S3Launcher()
            self.dst_s3.start()

        self.common_parameters = dict(
            hostname="localhost0",
            ydb_port=self.ydb.port,
            nbs_port=self.nbs.port,
            nbs2_port=self.nbs.port,
            nbs3_port=self.nbs.port,
            nbs4_port=self.nbs.port,
            nbs5_port=self.nbs.port,
            root_certs_file=str(self._root_certs_file),
            cert_file=str(self._cert_file),
            cert_key_file=str(self._cert_key_file),
            idx=0,
            disk_manager_binary_path=self.disk_manager_binary_path,
            base_disk_id_prefix=self.base_disk_id_prefix,
            creation_and_deletion_allowed_only_for_disks_with_id_prefix="",
            disable_disk_registry_based_disks=True,
            with_nemesis=with_nemesis,
            metadata_url=self.metadata_service.url,
        )

        self.initial_cpl_disk_manager = DiskManagerLauncher(
            **self.common_parameters,  # type: ignore
            is_dataplane=False,
            s3_port=self.src_s3.port if self.src_s3 is not None else None,
        )
        self.initial_dpl_disk_manager = DiskManagerLauncher(
            **self.common_parameters,  # type: ignore
            is_dataplane=True,
            migration_dst_ydb_port=self.secondary_ydb.port,
            dataplane_ydb_port=self.ydb.port,
            s3_port=self.src_s3.port if self.src_s3 is not None else None,
            s3_credentials_file=str(self.s3_credentials_file) if self.s3_credentials_file is not None else None,
            migration_dst_s3_port=self.dst_s3.port if self.dst_s3 is not None else None,
            migration_dst_s3_credentials_file=str(self.s3_credentials_file) if self.s3_credentials_file is not None else None,
            migrating_snapshots_inflight_limit=migrating_snapshots_inflight_limit,
        )

        self.initial_cpl_disk_manager.start()
        self.initial_dpl_disk_manager.start()
        self.client_config_path = self.initial_cpl_disk_manager.client_config_file
        self.server_config_path = self.initial_cpl_disk_manager.config_file
        self.secondary_dpl_disk_manager = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.initial_cpl_disk_manager.stop_daemon()
        self.initial_dpl_disk_manager.stop_daemon()
        if self.secondary_dpl_disk_manager is not None:
            self.secondary_dpl_disk_manager.stop_daemon()
        self.metadata_service.stop_service()
        self.nbs.stop_service()
        self.ydb.stop_service()
        self.secondary_ydb.stop_service()
        if self.src_s3 is not None:
            self.src_s3.stop_service()
        if self.dst_s3 is not None:
            self.dst_s3.stop_service()

    def admin(self, *args: str, input=None):
        return subprocess.check_output(
            [
                self.disk_manager_admin_binary_path,
                "--config", self.client_config_path,
                "--server-config", self.server_config_path,
                *args,
            ],
            input=input,
        ).decode()

    def wait_admin_task(self, *args, timeout_sec=360):
        stdout = self.admin(*args)
        task_id = stdout.replace("Task: ", "").replace("\n", "").replace("Operation: ", "")
        started_at = time.monotonic()
        while True:
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError(f"Timed out waiting for task '{task_id}'")
            output = self.admin("tasks", "get", "--id", task_id)
            status = json.loads(output)["status"]
            if status == "finished":
                break

            time.sleep(1)

    def blockstore_client(self, *args: str):
        return subprocess.check_output(
            [
                self.blockstore_client_binary_path,
                *args,
                "--secure-port", str(self.nbs.port), "--skip-cert-verification",
            ],
        ).decode()

    def create_new_disk(self, disk_id: str, size: int):
        _logger.info("Creating new disk with id %s, size %d", disk_id, size)
        self.admin(
            "disks",
            "create",
            "--cloud-id", "cloud",
            "--folder-id", "folder",
            "--zone-id", "zone-a",
            "--size", str(size),
            "--id", disk_id
        )
        return self.get_disk(disk_id)

    def get_disk(self, disk_id: str) -> '_Disk':
        output = self.admin("disks", "get", "--id", disk_id)
        disk_info = json.loads(output)
        return self._Disk(
            block_size=disk_info["block_size"],
            blocks_count=disk_info["blocks_count"],
            id=disk_info["id"]
        )

    def fill_disk(
            self,
            disk_id: str,
            start_block_index: int,
            blocks_count: int,
    ) -> str:
        unique_test_dir = Path(get_unique_path_for_current_test(yatest_common.output_path(), ""))
        ensure_path_exists(str(unique_test_dir))
        data_file = unique_test_dir / "disk_data.bin"
        try:
            disk = self.get_disk(disk_id)
            subprocess.check_call([
                "dd",
                "if=/dev/urandom",
                f"of={data_file}",
                f"bs={disk.block_size}",
                f"count={blocks_count}"
            ])

            self.blockstore_client(
                "writeblocks",
                "--disk-id", disk_id,
                "--start-index", str(start_block_index),
                "--input", str(data_file),
            )

            return compute_checksum(data_file.as_posix())
        finally:
            data_file.unlink(missing_ok=True)

    def create_snapshot(self, src_disk_id: str, snapshot_id: str):
        self.admin(
            "snapshots",
            "create",
            "--id", snapshot_id,
            "--zone-id", "zone-a",
            "--src-disk-id", src_disk_id,
            "--folder-id", "folder",
        )

    def create_disk_with_snapshot(self, disk_id: str, snapshot_id: str, size: int) -> str:
        disk = self.create_new_disk(disk_id, size)
        checksum = self.fill_disk(disk_id, 0, disk.blocks_count)
        self.create_snapshot(src_disk_id=disk_id, snapshot_id=snapshot_id)
        return checksum

    def delete_snapshot(self, snapshot_id: str):
        self.admin(
            "snapshots",
            "delete",
            "--id", snapshot_id,
            input=f"{snapshot_id}\n".encode(),
        )

    def create_image_from_snapshot(
        self,
        src_snapshot_id: str,
        image_id: str,
    ):
        self.wait_admin_task(
            "images",
            "create",
            "--id", image_id,
            "--src-snapshot-id", src_snapshot_id,
            "--folder-id", "folder",
        )

    def migrate_snapshot(self, snapshot_id: str, timeout_sec=360):
        self.wait_admin_task(
            "snapshots",
            "schedule_migrate_snapshot_task",
            "--id", snapshot_id,
        )

    def schedule_snapshot_migration(self, snapshot_id: str) -> str:
        stdout = self.admin(
            "snapshots",
            "schedule_migrate_snapshot_task",
            "--id", snapshot_id,
        )
        task_id = stdout.replace("Task: ", "").replace("\n", "")
        return task_id

    def get_task(self, task_id: str) -> dict:
        return json.loads(self.admin("tasks", "get", "--id", task_id))

    def pause_task(self, task_id: str):
        self.admin("tasks", "pause", "--id", task_id)

    def resume_task(self, task_id: str):
        self.admin("tasks", "resume", "--id", task_id)

    def cancel_task(self, task_id: str):
        self.admin("tasks", "cancel", "--id", task_id)

    def wait_for_task_to_end(self, task_id: str, timeout_sec=360) -> str:
        started_at = time.monotonic()
        while True:
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError(f"Timed out waiting for task '{task_id}' to end")
            status = self.get_task(task_id)["status"]
            if status in ("finished", "cancelled"):
                return status

            time.sleep(1)

    def check_task_is_not_ended(self, task_id: str):
        task = self.get_task(task_id)
        assert task["status"] in ("ready_to_run", "waiting_to_run", "running"), task
        assert task["error_code"] == 0, task

    def start_database_migration(self):
        stdout = self.admin(
            "snapshots",
            "schedule_migrate_snapshot_database_task",
        )
        task_id = stdout.replace("Task: ", "").replace("\n", "")
        return task_id

    def finish_database_migration(self, task_id: str):
        self.admin("tasks", "cancel", task_id)

    def list_snapshots(self) -> list[str]:
        stdout = self.admin("snapshots", "list")
        return [x for x in stdout.splitlines() if x != ""]

    def checksum_disk(self, disk_id: str, start_block_index: int = 0) -> str:
        unique_test_dir = Path(get_unique_path_for_current_test(yatest_common.output_path(), ""))
        ensure_path_exists(str(unique_test_dir))
        data_file = unique_test_dir / "disk_data.bin"
        try:
            self.blockstore_client(
                "readblocks",
                "--disk-id", disk_id,
                "--start-index", str(start_block_index),
                "--output", str(data_file),
                "--io-depth", "32",
                "--read-all"
            )
            return compute_checksum(str(data_file))
        finally:
            data_file.unlink(missing_ok=True)

    def create_disk_from_snapshot(self, snapshot_id: str, disk_id: str, size: int):
        self.admin(
            "disks",
            "create",
            "--folder-id", "folder",
            "--cloud-id", "cloud",
            "--zone-id", "zone-a",
            "--size", str(size),
            "--src-snapshot-id", snapshot_id,
            "--id", disk_id,
        )

    def create_disk_from_image(self, image_id: str, disk_id: str, size: int):
        self.wait_admin_task(
            "disks",
            "create",
            "--folder-id", "folder",
            "--cloud-id", "cloud",
            "--zone-id", "zone-a",
            "--size", str(size),
            "--src-image-id", image_id,
            "--id", disk_id
        )

    def switch_dataplane_to_new_db(self):
        self.initial_dpl_disk_manager.stop_daemon()
        self.secondary_dpl_disk_manager = DiskManagerLauncher(
            **self.common_parameters,  # type: ignore
            is_dataplane=True,
            dataplane_ydb_port=self.secondary_ydb.port,
            s3_port=self.dst_s3.port if self.dst_s3 is not None else None,
            s3_credentials_file=str(self.s3_credentials_file) if self.s3_credentials_file is not None else None,
        )
        self.secondary_dpl_disk_manager.start()

    def check_snapshots_after_switch(self, checksums_by_snapshot_id: dict, size: int):
        for snapshot_id, checksum in checksums_by_snapshot_id.items():
            restored_disk_id = f"restored_{snapshot_id}"
            self.create_disk_from_snapshot(snapshot_id, restored_disk_id, size)
            assert self.checksum_disk(restored_disk_id) == checksum

    def check_snapshot_collection_is_not_running(self):
        stdout = self.admin("tasks", "list", "running")
        for line in stdout.splitlines():
            if line == "":
                continue
            task = json.loads(line)
            assert task["task_type"] != "dataplane.CollectSnapshots", task

    def check_snapshot_is_collected_after_switch(self, snapshot_id: str):
        port = self.secondary_ydb.mon_port
        self.wait_for_snapshot_to_be_collected(port, snapshot_id)
        self.check_snapshot_data_is_deleted(port, snapshot_id)

    def wait_for_dpl_metric_equals(self, value, task_id=None, timeout_sec=360):
        started_at = time.monotonic()
        while True:
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError(f"Timed out waiting for dataplane metric to equal to {value}")
            metrics = self.initial_dpl_disk_manager.get_metrics().get("snapshots_migratingCount", [])
            if task_id is not None:
                metrics = [m for m in metrics if m.labels.get("id", "").strip('"') == task_id]
            [metric] = metrics or [None]
            time.sleep(1)
            if metric is None:
                continue
            if metric.value == value:
                break

    def select_from_ydb(self, port: int, query: str) -> list[dict]:
        url_suffix = "viewer/json/query?schema=multi&base64=false"
        conn = http.client.HTTPConnection("localhost", port)

        payload = json.dumps({
            "query": query,
            "database": self.database,
            "action": "execute-query",
            "syntax": "yql_v1",
            "stats": "none",
            "tracingLevel": 0,
            "limit_rows": 10000,
            "transaction_mode": "serializable-read-write",
            "base64": False
        })

        headers = {'Content-Type': 'application/json'}
        conn.request("POST", f"/{url_suffix}", payload, headers)

        response = conn.getresponse()
        data = response.read()
        conn.close()

        if response.status != http.client.OK:
            raise RuntimeError(
                f"YDB query '{query}' failed with HTTP status {response.status}: {data[:1000]!r}",
            )

        result = json.loads(data.decode())

        # A failed query must not look like an empty table.
        if "error" in result or "result" not in result:
            raise RuntimeError(f"YDB query '{query}' failed: {result}")

        if not result["result"]:
            return []

        columns = [col["name"] for col in result["result"][0]["columns"]]
        # An empty result set comes with null instead of rows.
        rows = result["result"][0]["rows"] or []

        return [dict(zip(columns, row)) for row in rows]

    def select_from_ydb_with_retries(self, port: int, query: str) -> list[dict]:
        max_retries = 5
        timeout_sec = 60
        started_at = time.monotonic()
        while True:
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError("Timed out waiting for snapshot database entries")
            try:
                return self.select_from_ydb(port, query)
            except Exception as e:
                if max_retries == 0:
                    raise e
                max_retries -= 1
                _logger.error(
                    "Error querying YDB: %s. Retries left: %d",
                    e,
                    max_retries,
                    exc_info=e,
                )
                time.sleep(0.1)

    def get_snapshot_database_entries(self, port: int, table: str = "snapshots") -> list[dict]:
        return self.select_from_ydb_with_retries(port, f"SELECT * FROM `snapshot/{table}`")

    def find_snapshot_database_entry(self, port: int, snapshot_id: str) -> dict | None:
        for entry in self.get_snapshot_database_entries(port):
            if entry["id"] == snapshot_id:
                return entry

        return None

    def get_snapshot_status(self, port: int, snapshot_id: str) -> int | None:
        entry = self.find_snapshot_database_entry(port, snapshot_id)
        if entry is None:
            return None

        return int(entry["status"])

    def get_snapshot_chunk_ids(self, port: int, snapshot_id: str) -> list[str]:
        rows = self.select_from_ydb_with_retries(
            port,
            f'SELECT chunk_id FROM `snapshot/chunk_map` WHERE snapshot_id = "{snapshot_id}"',
        )
        return sorted(row["chunk_id"] for row in rows)

    def list_s3_chunk_ids(self, s3: S3Launcher) -> list[str]:
        chunk_ids = []
        marker = ""
        while True:
            conn = http.client.HTTPConnection("localhost", s3.port)
            conn.request(
                "GET",
                f"/snapshot?prefix=snapshot/chunks/&marker={urllib.parse.quote(marker, safe='')}",
            )
            response = conn.getresponse()
            data = response.read().decode()
            conn.close()

            if response.status == http.client.NOT_FOUND:
                return chunk_ids
            if response.status != http.client.OK:
                raise RuntimeError(
                    f"S3 listing failed with HTTP status {response.status}: {data[:1000]!r}",
                )

            keys = re.findall(r"<Key>([^<]*)</Key>", data)
            chunk_ids += [key.rsplit("/", 1)[-1] for key in keys]
            if "<IsTruncated>true</IsTruncated>" not in data:
                return chunk_ids
            marker = keys[-1]

    def get_snapshot_blob_ids(self, port: int, snapshot_id: str) -> list[str]:
        # A chunk id is "<task id>.<snapshot id>.<chunk index>".
        infix = f".{snapshot_id}."
        rows = self.select_from_ydb_with_retries(
            port,
            f'SELECT chunk_id FROM `snapshot/chunk_blobs` WHERE chunk_id LIKE "%{infix}%"',
        )
        chunk_ids = {row["chunk_id"] for row in rows}

        s3 = self.src_s3 if port == self.ydb.mon_port else self.dst_s3
        if s3 is not None:
            chunk_ids.update(self.list_s3_chunk_ids(s3))

        return sorted(chunk_id for chunk_id in chunk_ids if infix in chunk_id)

    # The chunk gets other data with a matching checksum, so only the checksum
    # of the whole snapshot shows the damage.
    def corrupt_snapshot_chunk(self, port: int, snapshot_id: str, chunk_index: int):
        [row] = self.select_from_ydb_with_retries(
            port,
            "SELECT chunk_id FROM `snapshot/chunk_map`"
            f' WHERE snapshot_id = "{snapshot_id}" AND chunk_index = {chunk_index}',
        )
        chunk_id = row["chunk_id"]

        data = b"a" * _CHUNK_SIZE
        checksum = zlib.crc32(data)

        s3 = self.src_s3 if port == self.ydb.mon_port else self.dst_s3
        if s3 is None:
            # The trailing select gives the query a result.
            self.select_from_ydb(
                port,
                "UPDATE `snapshot/chunk_blobs` SET"
                f' data = ListConcat(ListReplicate("a", {_CHUNK_SIZE})),'
                f" checksum = {checksum}u,"
                ' compression = ""u'
                f' WHERE chunk_id = "{chunk_id}" AND referer = "";'
                " SELECT 1;",
            )
            return

        conn = http.client.HTTPConnection("localhost", s3.port)
        conn.request(
            "PUT",
            f"/snapshot/snapshot/chunks/{urllib.parse.quote(chunk_id)}",
            data,
            {
                # The S3 mock rejects requests to existing objects without it.
                "Authorization": "AWS test",
                "x-amz-meta-checksum": str(checksum),
            },
        )
        response = conn.getresponse()
        body = response.read()
        conn.close()

        if response.status != http.client.OK:
            raise RuntimeError(
                f"S3 put failed with HTTP status {response.status}: {body[:1000]!r}",
            )

    def check_snapshot_data_is_deleted(self, port: int, snapshot_id: str):
        assert self.get_snapshot_chunk_ids(port, snapshot_id) == []
        assert self.get_snapshot_blob_ids(port, snapshot_id) == []

    def wait_for(self, condition, description: str, timeout_sec=360):
        started_at = time.monotonic()
        while True:
            result = condition()
            if result:
                return result
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError(f"Timed out waiting for {description}")

            time.sleep(0.5)

    def wait_for_snapshot_database_entry(
        self,
        port: int,
        snapshot_id: str,
        timeout_sec=360,
    ) -> dict:
        started_at = time.monotonic()
        while True:
            if time.monotonic() - started_at > timeout_sec:
                raise TimeoutError(
                    f"Timed out waiting for snapshot '{snapshot_id}' database entry",
                )
            entry = self.find_snapshot_database_entry(port, snapshot_id)
            if entry is not None:
                return entry

            time.sleep(0.1)

    def wait_for_snapshot_status(self, port: int, snapshot_id: str, status: int):
        self.wait_for(
            lambda: self.get_snapshot_status(port, snapshot_id) == status,
            f"snapshot '{snapshot_id}' to have status {status}",
        )

    def wait_for_snapshot_to_be_collected(self, port: int, snapshot_id: str):
        self.wait_for(
            lambda: self.find_snapshot_database_entry(port, snapshot_id) is None,
            f"snapshot '{snapshot_id}' to be collected",
        )

    def pause_snapshot_migration(self, snapshot_id: str) -> str:
        port = self.secondary_ydb.mon_port
        task_id = self.wait_for_snapshot_database_entry(port, snapshot_id)["create_task_id"]
        self.wait_for(
            lambda: len(self.get_snapshot_chunk_ids(port, snapshot_id)) != 0,
            f"chunks of snapshot '{snapshot_id}' to be copied",
        )
        self.pause_task(task_id)
        assert self.get_snapshot_status(port, snapshot_id) != _SNAPSHOT_STATUS_READY
        return task_id


@pytest.mark.parametrize(
    ["use_s3_as_src", "use_s3_as_dst", "with_nemesis"],
    [
        (True, False, True),
        (False, True, False),
        (True, True, False),
        (False, False, False),
    ]
)
def test_disk_manager_single_snapshot_migration(
    use_s3_as_src,
    use_s3_as_dst,
    with_nemesis,
):
    with _MigrationTestSetup(
        use_s3_as_src=use_s3_as_src,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=10,
        with_nemesis=with_nemesis,
    ) as setup:
        assert setup.list_snapshots() == []
        disk_size = 16 * 1024 * 1024
        initial_disk_id = "example"
        snapshot_id = "snapshot1"
        created_disk = setup.create_new_disk(initial_disk_id, disk_size)
        checksum = setup.fill_disk("example", 0, created_disk.blocks_count)
        setup.create_snapshot(src_disk_id=initial_disk_id, snapshot_id=snapshot_id)
        setup.migrate_snapshot(snapshot_id)
        setup.switch_dataplane_to_new_db()
        new_disk = "new_example"
        setup.create_disk_from_snapshot(snapshot_id=snapshot_id, disk_id=new_disk, size=disk_size)
        new_checksum = setup.checksum_disk(new_disk)
        assert new_checksum == checksum


@pytest.mark.parametrize(
    ["use_s3_as_src", "use_s3_as_dst", "with_nemesis"],
    [
        (False, False, True),
        (False, True, False),
        (True, False, False),
        (True, True, False),
    ]
)
def test_disk_manager_several_migrations_do_not_overlap(
    use_s3_as_src,
    use_s3_as_dst,
    with_nemesis,
):
    with _MigrationTestSetup(
        use_s3_as_src=use_s3_as_src,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=1,
        with_nemesis=with_nemesis,
    ) as setup:
        assert setup.list_snapshots() == []
        # Test that checks that several migration do not corrupt each other
        # There is a problem with snapshot migration where incorrect base snapshot
        # id is assigned to migrating snapshots. Check if the problem does not lead to
        # data corruption during several migrations.
        # See:  https://github.com/ydb-platform/nbs/issues/4742
        disk_size = 16 * 1024 * 1024
        first_disk_id = "disk1"
        first_snapshot_id = "snapshot1"
        first_image_id = "image1"
        setup.create_new_disk(first_disk_id, disk_size)
        block_size = setup.get_disk(first_disk_id).block_size
        # Fill the second half of the disk, to make shure data chunks in first
        # and second disks do not overlap.
        setup.fill_disk(
            first_disk_id,
            start_block_index=disk_size // block_size // 2,
            blocks_count=disk_size // block_size // 2,
        )
        first_disk_checksum = setup.checksum_disk(first_disk_id)
        setup.create_snapshot(src_disk_id=first_disk_id, snapshot_id=first_snapshot_id)
        setup.create_image_from_snapshot(
            src_snapshot_id=first_snapshot_id,
            image_id=first_image_id,
        )
        setup.migrate_snapshot(first_image_id)
        second_disk_id = "disk2"
        second_snapshot_id = "snapshot2"
        second_image_id = "image2"
        setup.create_new_disk(second_disk_id, disk_size)
        # Fill the first half of the disk.
        setup.fill_disk(
            second_disk_id,
            start_block_index=0,
            blocks_count=disk_size // block_size // 2,
        )
        second_disk_full_checksum = setup.checksum_disk(second_disk_id)
        setup.create_snapshot(src_disk_id=second_disk_id, snapshot_id=second_snapshot_id)
        setup.create_image_from_snapshot(
            src_snapshot_id=second_snapshot_id,
            image_id=second_image_id,
        )
        setup.migrate_snapshot(second_image_id)

        setup.switch_dataplane_to_new_db()
        first_disk_restored_id = "restored_disk1"
        setup.create_disk_from_image(
            image_id=first_image_id,
            disk_id=first_disk_restored_id,
            size=disk_size,
        )
        restored_checksum = setup.checksum_disk(first_disk_restored_id)
        assert restored_checksum == first_disk_checksum
        second_disk_restored_id = "restored_disk2"
        setup.create_disk_from_image(
            image_id=second_image_id,
            disk_id=second_disk_restored_id,
            size=disk_size,
        )
        restored_checksum = setup.checksum_disk(second_disk_restored_id)
        assert restored_checksum == second_disk_full_checksum
        # Check for repro of issue-4742
        database_entries = setup.get_snapshot_database_entries(
            setup.secondary_ydb.mon_port,
        )
        assert len(database_entries) == 2
        for record in database_entries:
            assert record['base_snapshot_id'] == ""


@dataclasses.dataclass
class _SingleSnapshotMigrationConfig:
    src_disk_id: str
    snapshot_id: str
    checksum: str
    dst_disk_id: str
    size: int


@pytest.mark.parametrize(
    [
        "use_s3_as_src",
        "use_s3_as_dst",
        "migrating_snapshots_inflight_limit",
        "with_nemesis",
    ],
    [
        (False, True, 10, False),
        (True, False, 10, False),
        (True, True, 10, True),
        (False, False, 4, False),
    ]
)
def test_disk_manager_dataplane_database_migration(
    use_s3_as_src,
    use_s3_as_dst,
    migrating_snapshots_inflight_limit,
    with_nemesis,
):
    with _MigrationTestSetup(
        use_s3_as_src=use_s3_as_src,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=migrating_snapshots_inflight_limit,
        with_nemesis=with_nemesis,
    ) as setup:
        assert setup.list_snapshots() == []
        snapshot_count = 10
        migration_configs = [
            _SingleSnapshotMigrationConfig(
                src_disk_id=f"disk_{i}",
                snapshot_id=f"snapshot_{i}",
                dst_disk_id=f"new_disk_{i}",
                checksum="",
                size=8 * 1024 * 1024,
            ) for i in range(snapshot_count)
        ]

        # Create disks and snapshots before migration
        for config in migration_configs[:snapshot_count // 2]:
            disk = setup.create_new_disk(config.src_disk_id, config.size)
            config.checksum = setup.fill_disk(config.src_disk_id, 0, disk.blocks_count)
            setup.create_snapshot(
                src_disk_id=config.src_disk_id,
                snapshot_id=config.snapshot_id,
            )

        while len(setup.list_snapshots()) != snapshot_count // 2:
            _logger.info("Waiting for initial snapshots to be created")
            time.sleep(1)

        # Prepare disks to create snapshots from during migration
        for config in migration_configs[snapshot_count // 2:]:
            disk = setup.create_new_disk(config.src_disk_id, config.size)
            config.checksum = setup.fill_disk(config.src_disk_id, 0, disk.blocks_count)

        task_id = setup.start_database_migration()

        setup.wait_for_dpl_metric_equals(0)
        # Create snapshots during migration
        for config in migration_configs[snapshot_count // 2:]:
            setup.create_snapshot(
                src_disk_id=config.src_disk_id,
                snapshot_id=config.snapshot_id)

        # Wait for snapshots to be created
        while len(setup.list_snapshots()) != snapshot_count:
            _logger.info("Waiting for snapshots to be created during migration")
            time.sleep(1)

        setup.wait_for_dpl_metric_equals(0)
        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()
        for config in migration_configs:
            setup.create_disk_from_snapshot(
                snapshot_id=config.snapshot_id,
                disk_id=config.dst_disk_id,
                size=config.size,
            )
            new_checksum = setup.checksum_disk(config.dst_disk_id)
            assert new_checksum == config.checksum


@pytest.mark.parametrize(
    ["use_s3_as_src", "use_s3_as_dst", "with_nemesis"],
    [
        (False, False, True),
        (False, True, False),
        (True, False, False),
        (True, True, False),
    ],
)
def test_disk_manager_snapshot_database_migration_with_incremental_snapshot(
    use_s3_as_src,
    use_s3_as_dst,
    with_nemesis,
):
    with _MigrationTestSetup(
        use_s3_as_src=use_s3_as_src,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=5,
        with_nemesis=with_nemesis,
    ) as setup:
        assert setup.list_snapshots() == []
        checksums_by_snapshot_id = collections.OrderedDict()
        disk_size = 16 * 1024 * 1024
        initial_disk_id = "example"
        base_snapshot_id = "base_snapshot"

        # Create initial disk and base snapshot
        created_disk = setup.create_new_disk(initial_disk_id, disk_size)
        checksum = setup.fill_disk(initial_disk_id, 0, created_disk.blocks_count)
        setup.create_snapshot(src_disk_id=initial_disk_id, snapshot_id=base_snapshot_id)
        checksums_by_snapshot_id[base_snapshot_id] = setup.checksum_disk(initial_disk_id)
        # Create a long incremental chain, with the size
        # greater than migrating_snapshots_inflight_limit
        for i in range(10):
            intermediate_snapshot_id = f"intermediate_snapshot_{i}"
            setup.fill_disk(
                initial_disk_id,
                start_block_index=i % created_disk.blocks_count,
                blocks_count=1,
            )
            checksums_by_snapshot_id[intermediate_snapshot_id] = setup.checksum_disk(initial_disk_id)
            setup.create_snapshot(
                src_disk_id=initial_disk_id,
                snapshot_id=intermediate_snapshot_id,
            )

        task_id = setup.start_database_migration()
        setup.wait_for_dpl_metric_equals(0)
        # Create incremental snapshots during migration
        for i in range(10, 20):
            intermediate_snapshot_id = f"intermediate_snapshot_{i}"
            setup.fill_disk(
                initial_disk_id,
                start_block_index=i % created_disk.blocks_count,
                blocks_count=1,
            )
            checksums_by_snapshot_id[intermediate_snapshot_id] = setup.checksum_disk(initial_disk_id)
            setup.create_snapshot(
                src_disk_id=initial_disk_id,
                snapshot_id=intermediate_snapshot_id,
            )
        setup.wait_for_dpl_metric_equals(0)
        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()
        for snapshot_id, checksum in checksums_by_snapshot_id.items():
            new_disk_id = f"new_disk_from_{snapshot_id}"
            setup.create_disk_from_snapshot(
                snapshot_id=snapshot_id,
                disk_id=new_disk_id,
                size=disk_size,
            )
            new_checksum = setup.checksum_disk(new_disk_id)
            assert new_checksum == checksum

        database_entries = setup.get_snapshot_database_entries(
            setup.secondary_ydb.mon_port,
        )
        assert len(database_entries) == len(checksums_by_snapshot_id)
        # Incrementality is not preserved: every migrated snapshot is a full
        # one and the disk has no base for its next snapshot.
        for record in database_entries:
            assert record['base_snapshot_id'] == ""
        assert setup.get_snapshot_database_entries(
            setup.secondary_ydb.mon_port,
            table="incremental",
        ) == []


# The switch restarts only the dataplane: the control plane goes on requesting
# S3 for new snapshots when the source uses S3. This test takes snapshots after
# the switch, so a source with S3 needs a destination with S3.
@pytest.mark.parametrize(
    ["deleted_snapshot_id", "use_s3_as_src", "use_s3_as_dst"],
    [
        # The base snapshot is deleted, its child survives.
        ("parent_snapshot", False, False),
        ("parent_snapshot", True, True),
        # A child snapshot is deleted, its base survives.
        ("grandchild_snapshot", True, True),
        # A snapshot in the middle of the chain is deleted.
        ("child_snapshot", False, True),
    ],
)
def test_disk_manager_snapshot_database_migration_with_snapshot_deleting_before_migration(
    deleted_snapshot_id,
    use_s3_as_src,
    use_s3_as_dst,
):
    with _MigrationTestSetup(
        use_s3_as_src=use_s3_as_src,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        disk_size = 16 * 1024 * 1024
        disk_id = "disk"
        parent_snapshot_id = "parent_snapshot"
        child_snapshot_id = "child_snapshot"
        grandchild_snapshot_id = "grandchild_snapshot"

        disk = setup.create_new_disk(disk_id, disk_size)
        setup.fill_disk(disk_id, 0, disk.blocks_count)
        setup.create_snapshot(disk_id, parent_snapshot_id)

        checksums_by_snapshot_id = {
            parent_snapshot_id: setup.checksum_disk(disk_id),
        }
        for snapshot_id, block_index in [
            (child_snapshot_id, 0),
            (grandchild_snapshot_id, disk.blocks_count // 2),
        ]:
            # Retain unchanged chunks from the parent as well as new data.
            setup.fill_disk(disk_id, block_index, 1)
            setup.create_snapshot(disk_id, snapshot_id)
            checksums_by_snapshot_id[snapshot_id] = setup.checksum_disk(disk_id)

        source_base_snapshot_ids = {
            entry["id"]: entry["base_snapshot_id"]
            for entry in setup.get_snapshot_database_entries(setup.ydb.mon_port)
        }
        assert source_base_snapshot_ids == {
            parent_snapshot_id: "",
            child_snapshot_id: parent_snapshot_id,
            grandchild_snapshot_id: child_snapshot_id,
        }

        setup.delete_snapshot(deleted_snapshot_id)
        del checksums_by_snapshot_id[deleted_snapshot_id]
        del source_base_snapshot_ids[deleted_snapshot_id]
        # Snapshots are not collected once the migration is configured: the
        # deleted snapshot stays in the source database as deleting.
        setup.wait_for_snapshot_status(
            setup.ydb.mon_port,
            deleted_snapshot_id,
            _SNAPSHOT_STATUS_DELETING,
        )
        source_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.ydb.mon_port)
            if entry["id"] != deleted_snapshot_id
        }

        # The surviving snapshots keep their bases: a child of the deleted
        # snapshot still refers to it.
        assert {
            snapshot_id: entry["base_snapshot_id"]
            for snapshot_id, entry in source_entries.items()
        } == source_base_snapshot_ids

        task_id = setup.start_database_migration()
        setup.wait_for_dpl_metric_equals(0)

        destination_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.secondary_ydb.mon_port)
        }
        assert set(destination_entries) == set(checksums_by_snapshot_id)
        for snapshot_id, entry in destination_entries.items():
            # A zero backlog must correspond to Ready destination snapshots.
            assert int(entry["status"]) == 1
            # The copies keep the disk and the checkpoint of their sources:
            # deleting a copy deletes its checkpoint.
            for column in ["zone_id", "disk_id", "checkpoint_id"]:
                assert entry[column] != ""
                assert entry[column] == source_entries[snapshot_id][column]
            # The copies are independent full snapshots.
            for column in ["base_snapshot_id", "base_checkpoint_id"]:
                assert entry[column] == ""
        assert setup.get_snapshot_database_entries(
            setup.secondary_ydb.mon_port,
            table="incremental",
        ) == []

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()
        for snapshot_id, checksum in checksums_by_snapshot_id.items():
            restored_disk_id = f"restored_{snapshot_id}"
            setup.create_disk_from_snapshot(snapshot_id, restored_disk_id, disk_size)
            assert setup.checksum_disk(restored_disk_id) == checksum

        # The disk is written to and snapshotted again after the switch. Its
        # first snapshot in the new database is a full one, the next one is
        # incremental, and each restores to the data the disk had when the
        # snapshot was taken.
        first_new_snapshot_id = "first_new_snapshot"
        second_new_snapshot_id = "second_new_snapshot"
        new_checksums_by_snapshot_id = {}
        for snapshot_id, block_index in [
            (first_new_snapshot_id, 3 * disk.blocks_count // 4),
            (second_new_snapshot_id, disk.blocks_count // 4),
        ]:
            # Each write goes to a chunk that the other snapshots of the chain
            # have not changed.
            setup.fill_disk(disk_id, block_index, 1)
            setup.create_snapshot(disk_id, snapshot_id)
            new_checksums_by_snapshot_id[snapshot_id] = setup.checksum_disk(disk_id)
        for snapshot_id, checksum in new_checksums_by_snapshot_id.items():
            restored_disk_id = f"restored_{snapshot_id}"
            setup.create_disk_from_snapshot(snapshot_id, restored_disk_id, disk_size)
            assert setup.checksum_disk(restored_disk_id) == checksum

        destination_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.secondary_ydb.mon_port)
        }
        assert destination_entries[first_new_snapshot_id]["base_snapshot_id"] == ""
        assert destination_entries[second_new_snapshot_id]["base_snapshot_id"] == first_new_snapshot_id
        incremental_entries = setup.get_snapshot_database_entries(
            setup.secondary_ydb.mon_port,
            table="incremental",
        )
        assert [(entry["disk_id"], entry["snapshot_id"]) for entry in incremental_entries] == [
            (disk_id, second_new_snapshot_id),
        ]


def test_disk_manager_snapshot_database_migration_with_base_snapshot_deleted_during_migration():
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=True,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        # The base snapshot should be large enough to be still migrating when
        # its migration task is paused.
        disk_size = 1024 * 1024 * 1024
        disk_id = "disk"
        base_snapshot_id = "base_snapshot"
        snapshot_id = "snapshot"

        disk = setup.create_new_disk(disk_id, disk_size)
        setup.fill_disk(disk_id, 0, disk.blocks_count)
        setup.create_snapshot(disk_id, base_snapshot_id)

        # Retain unchanged chunks from the base as well as new data.
        setup.fill_disk(disk_id, 0, 1)
        setup.create_snapshot(disk_id, snapshot_id)
        checksum = setup.checksum_disk(disk_id)

        source_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.ydb.mon_port)
        }
        assert source_entries[snapshot_id]["base_snapshot_id"] == base_snapshot_id

        # Delete the base snapshot while it is being migrated. The deletion
        # takes longer to take effect than the migration takes to complete, so
        # the migration is paused in the meantime.
        base_migration_task_id = setup.schedule_snapshot_migration(base_snapshot_id)
        setup.wait_for_snapshot_database_entry(
            setup.secondary_ydb.mon_port,
            base_snapshot_id,
        )
        try:
            setup.pause_task(base_migration_task_id)
        except subprocess.CalledProcessError:
            # A task that has ended can't be paused.
            output = setup.admin("tasks", "get", "--id", base_migration_task_id)
            assert json.loads(output)["status"] != "finished", (
                "The base snapshot was migrated before its migration task was paused,"
                " the snapshot should be larger"
            )
            raise
        setup.delete_snapshot(base_snapshot_id)
        setup.resume_task(base_migration_task_id)
        assert setup.wait_for_task_to_end(base_migration_task_id) == "finished"

        destination_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.secondary_ydb.mon_port)
        }
        assert set(destination_entries) == {base_snapshot_id}

        task_id = setup.start_database_migration()
        setup.wait_for_dpl_metric_equals(0)

        destination_entries = {
            entry["id"]: entry
            for entry in setup.get_snapshot_database_entries(setup.secondary_ydb.mon_port)
        }
        # The database migration leaves the base snapshot in Deleting status,
        # nothing collects it in the destination database before the cutover.
        assert int(destination_entries[base_snapshot_id]["status"]) == 2
        # The snapshot is migrated without its base.
        assert int(destination_entries[snapshot_id]["status"]) == 1
        assert destination_entries[snapshot_id]["base_snapshot_id"] == ""

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()
        restored_disk_id = f"restored_{snapshot_id}"
        setup.create_disk_from_snapshot(snapshot_id, restored_disk_id, disk_size)
        assert setup.checksum_disk(restored_disk_id) == checksum


def test_disk_manager_snapshot_database_migration_with_snapshot_deleted_during_its_migration():
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=True,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        src_port = setup.ydb.mon_port
        dst_port = setup.secondary_ydb.mon_port
        deleted_snapshot_size = 1024 * 1024 * 1024
        deleted_snapshot_id = "deleted_snapshot"
        snapshot_size = 16 * 1024 * 1024

        setup.create_disk_with_snapshot("deleted_disk", deleted_snapshot_id, deleted_snapshot_size)
        checksums_by_snapshot_id = {}
        for i in range(2):
            snapshot_id = f"snapshot_{i}"
            checksums_by_snapshot_id[snapshot_id] = setup.create_disk_with_snapshot(
                f"disk_{i}",
                snapshot_id,
                snapshot_size,
            )

        task_id = setup.start_database_migration()

        snapshot_migration_task_id = setup.pause_snapshot_migration(deleted_snapshot_id)
        setup.delete_snapshot(deleted_snapshot_id)
        setup.wait_for_snapshot_status(src_port, deleted_snapshot_id, _SNAPSHOT_STATUS_DELETING)
        setup.resume_task(snapshot_migration_task_id)

        assert setup.wait_for_task_to_end(snapshot_migration_task_id) == "finished"
        setup.wait_for_dpl_metric_equals(0)
        setup.check_task_is_not_ended(task_id)

        assert setup.get_snapshot_status(dst_port, deleted_snapshot_id) == _SNAPSHOT_STATUS_DELETING
        chunk_ids = setup.get_snapshot_chunk_ids(dst_port, deleted_snapshot_id)
        assert len(chunk_ids) != 0
        blob_ids = setup.get_snapshot_blob_ids(dst_port, deleted_snapshot_id)
        assert len(blob_ids) != 0

        snapshot_id = "snapshot_created_during_migration"
        checksums_by_snapshot_id[snapshot_id] = setup.create_disk_with_snapshot(
            "disk_created_during_migration",
            snapshot_id,
            snapshot_size,
        )
        for snapshot_id in checksums_by_snapshot_id:
            setup.wait_for_snapshot_status(dst_port, snapshot_id, _SNAPSHOT_STATUS_READY)
        setup.wait_for_dpl_metric_equals(0)
        setup.check_task_is_not_ended(task_id)

        assert setup.get_snapshot_status(dst_port, deleted_snapshot_id) == _SNAPSHOT_STATUS_DELETING
        assert setup.get_snapshot_chunk_ids(dst_port, deleted_snapshot_id) == chunk_ids
        assert setup.get_snapshot_blob_ids(dst_port, deleted_snapshot_id) == blob_ids

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()

        setup.check_snapshot_is_collected_after_switch(deleted_snapshot_id)
        setup.check_snapshots_after_switch(checksums_by_snapshot_id, snapshot_size)


def test_disk_manager_snapshot_database_migration_with_migrated_snapshot_deleted():
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=False,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        src_port = setup.ydb.mon_port
        dst_port = setup.secondary_ydb.mon_port
        snapshot_size = 16 * 1024 * 1024
        deleted_snapshot_id = "deleted_snapshot"

        setup.create_disk_with_snapshot("deleted_disk", deleted_snapshot_id, snapshot_size)
        checksums_by_snapshot_id = {}
        for i in range(2):
            snapshot_id = f"snapshot_{i}"
            checksums_by_snapshot_id[snapshot_id] = setup.create_disk_with_snapshot(
                f"disk_{i}",
                snapshot_id,
                snapshot_size,
            )

        task_id = setup.start_database_migration()
        setup.wait_for_dpl_metric_equals(0)
        assert setup.get_snapshot_status(dst_port, deleted_snapshot_id) == _SNAPSHOT_STATUS_READY
        chunk_ids = setup.get_snapshot_chunk_ids(dst_port, deleted_snapshot_id)
        assert len(chunk_ids) != 0
        assert setup.get_snapshot_blob_ids(dst_port, deleted_snapshot_id) == chunk_ids

        copy_task_id = setup.schedule_snapshot_migration(deleted_snapshot_id)
        assert setup.wait_for_task_to_end(copy_task_id) == "finished"
        copy_task_state = setup.get_task(copy_task_id)["state"]
        assert copy_task_state["ChunkCount"] != 0
        assert "TransferredChunkCount" not in copy_task_state

        copy_task_id = setup.schedule_snapshot_migration("nonexistent_snapshot")
        assert setup.wait_for_task_to_end(copy_task_id) == "finished"
        assert setup.find_snapshot_database_entry(dst_port, "nonexistent_snapshot") is None

        setup.delete_snapshot(deleted_snapshot_id)

        setup.wait_for_snapshot_status(dst_port, deleted_snapshot_id, _SNAPSHOT_STATUS_DELETING)
        assert setup.get_snapshot_status(src_port, deleted_snapshot_id) == _SNAPSHOT_STATUS_DELETING
        assert setup.get_snapshot_chunk_ids(dst_port, deleted_snapshot_id) == chunk_ids
        assert setup.get_snapshot_blob_ids(dst_port, deleted_snapshot_id) == chunk_ids

        setup.wait_for_dpl_metric_equals(0)
        setup.check_task_is_not_ended(task_id)

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()

        setup.check_snapshot_is_collected_after_switch(deleted_snapshot_id)
        setup.check_snapshots_after_switch(checksums_by_snapshot_id, snapshot_size)


def test_disk_manager_snapshot_database_migration_with_cancelled_snapshot_migration():
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=True,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        dst_port = setup.secondary_ydb.mon_port
        snapshot_size = 1024 * 1024 * 1024
        snapshot_id = "snapshot"

        checksum = setup.create_disk_with_snapshot("disk", snapshot_id, snapshot_size)

        task_id = setup.start_database_migration()

        snapshot_migration_task_id = setup.pause_snapshot_migration(snapshot_id)
        setup.cancel_task(snapshot_migration_task_id)
        assert setup.wait_for_task_to_end(snapshot_migration_task_id) == "cancelled"

        assert setup.wait_for_task_to_end(task_id) == "cancelled"
        assert setup.get_task(task_id)["error_code"] != 0
        assert setup.get_snapshot_status(dst_port, snapshot_id) == _SNAPSHOT_STATUS_CREATING

        task_id = setup.start_database_migration()
        setup.wait_for_dpl_metric_equals(0, task_id)
        setup.check_task_is_not_ended(task_id)
        assert setup.get_snapshot_status(dst_port, snapshot_id) == _SNAPSHOT_STATUS_READY

        chunk_ids = setup.get_snapshot_chunk_ids(dst_port, snapshot_id)
        assert len(chunk_ids) != 0
        for chunk_id in chunk_ids:
            assert chunk_id.startswith(snapshot_migration_task_id)

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()

        setup.check_snapshots_after_switch({snapshot_id: checksum}, snapshot_size)


def test_disk_manager_snapshot_database_migration_with_snapshot_deleted_after_cancelled_migration():
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=True,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        src_port = setup.ydb.mon_port
        dst_port = setup.secondary_ydb.mon_port
        deleted_snapshot_size = 1024 * 1024 * 1024
        deleted_snapshot_id = "deleted_snapshot"
        snapshot_size = 16 * 1024 * 1024
        snapshot_id = "snapshot"

        setup.create_disk_with_snapshot("deleted_disk", deleted_snapshot_id, deleted_snapshot_size)
        checksum = setup.create_disk_with_snapshot("disk", snapshot_id, snapshot_size)

        setup.schedule_snapshot_migration(deleted_snapshot_id)
        snapshot_migration_task_id = setup.pause_snapshot_migration(deleted_snapshot_id)
        setup.cancel_task(snapshot_migration_task_id)
        assert setup.wait_for_task_to_end(snapshot_migration_task_id) == "cancelled"

        assert setup.get_snapshot_status(dst_port, deleted_snapshot_id) == _SNAPSHOT_STATUS_CREATING

        setup.delete_snapshot(deleted_snapshot_id)
        setup.wait_for_snapshot_status(src_port, deleted_snapshot_id, _SNAPSHOT_STATUS_DELETING)

        task_id = setup.start_database_migration()
        setup.wait_for_snapshot_status(dst_port, deleted_snapshot_id, _SNAPSHOT_STATUS_DELETING)
        setup.wait_for_snapshot_status(dst_port, snapshot_id, _SNAPSHOT_STATUS_READY)
        setup.wait_for_dpl_metric_equals(0)
        setup.check_task_is_not_ended(task_id)

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()

        setup.check_snapshot_is_collected_after_switch(deleted_snapshot_id)
        setup.check_snapshots_after_switch({snapshot_id: checksum}, snapshot_size)


def test_disk_manager_snapshot_database_migration_with_snapshots_deleted_during_migration():
    with _MigrationTestSetup(
        use_s3_as_src=True,
        use_s3_as_dst=False,
        migrating_snapshots_inflight_limit=1,
    ) as setup:
        src_port = setup.ydb.mon_port
        dst_port = setup.secondary_ydb.mon_port
        snapshot_size = 16 * 1024 * 1024
        snapshot_count = 8

        checksums_by_snapshot_id = {}
        for i in range(snapshot_count):
            snapshot_id = f"snapshot_{i}"
            checksums_by_snapshot_id[snapshot_id] = setup.create_disk_with_snapshot(
                f"disk_{i}",
                snapshot_id,
                snapshot_size,
            )

        task_id = setup.start_database_migration()

        deleted_snapshot_ids = [f"snapshot_{i}" for i in range(0, snapshot_count, 2)]
        for snapshot_id in deleted_snapshot_ids:
            setup.delete_snapshot(snapshot_id)
            del checksums_by_snapshot_id[snapshot_id]

        for snapshot_id in deleted_snapshot_ids:
            setup.wait_for_snapshot_status(src_port, snapshot_id, _SNAPSHOT_STATUS_DELETING)

        snapshot_id = "snapshot_created_during_migration"
        checksums_by_snapshot_id[snapshot_id] = setup.create_disk_with_snapshot(
            "disk_created_during_migration",
            snapshot_id,
            snapshot_size,
        )

        for snapshot_id in checksums_by_snapshot_id:
            setup.wait_for_snapshot_status(dst_port, snapshot_id, _SNAPSHOT_STATUS_READY)
        setup.wait_for_dpl_metric_equals(0)
        setup.check_task_is_not_ended(task_id)
        setup.check_snapshot_collection_is_not_running()

        for snapshot_id in deleted_snapshot_ids:
            setup.wait_for(
                lambda: setup.get_snapshot_status(dst_port, snapshot_id) in (None, _SNAPSHOT_STATUS_DELETING),
                f"the copy of deleted snapshot '{snapshot_id}' to be marked as deleting",
            )

        setup.finish_database_migration(task_id)
        setup.switch_dataplane_to_new_db()

        for snapshot_id in deleted_snapshot_ids:
            setup.check_snapshot_is_collected_after_switch(snapshot_id)
        setup.check_snapshots_after_switch(checksums_by_snapshot_id, snapshot_size)


@pytest.mark.parametrize("use_s3_as_dst", [False, True])
def test_disk_manager_snapshot_migration_fails_on_corrupted_copy(use_s3_as_dst):
    with _MigrationTestSetup(
        use_s3_as_src=False,
        use_s3_as_dst=use_s3_as_dst,
        migrating_snapshots_inflight_limit=5,
    ) as setup:
        dst_port = setup.secondary_ydb.mon_port
        snapshot_size = 16 * 1024 * 1024
        snapshot_id = "snapshot"
        corrupted_snapshot_id = "corrupted_snapshot"

        checksum = setup.create_disk_with_snapshot("disk", snapshot_id, snapshot_size)
        setup.create_disk_with_snapshot("corrupted_disk", corrupted_snapshot_id, snapshot_size)

        # The copy is corrupted when nothing writes to it. The next migration
        # of the snapshot finds the copy ready and compares the checksums.
        setup.migrate_snapshot(corrupted_snapshot_id)
        setup.corrupt_snapshot_chunk(dst_port, corrupted_snapshot_id, 0)

        task_id = setup.schedule_snapshot_migration(snapshot_id)
        corrupted_snapshot_task_id = setup.schedule_snapshot_migration(corrupted_snapshot_id)

        assert setup.wait_for_task_to_end(task_id) == "finished"
        assert setup.wait_for_task_to_end(corrupted_snapshot_task_id) == "cancelled"
        error_message = setup.get_task(corrupted_snapshot_task_id)["error_message"]
        assert f"checksum mismatch for snapshot {corrupted_snapshot_id}" in error_message

        setup.switch_dataplane_to_new_db()
        setup.check_snapshots_after_switch({snapshot_id: checksum}, snapshot_size)
