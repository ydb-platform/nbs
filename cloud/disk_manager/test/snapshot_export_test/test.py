import hashlib
import json
import logging
import re
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pathlib import Path
from typing import NamedTuple

import pytest
import boto3
import lz4.frame
import ydb

import contrib.ydb.tests.library.common.yatest_common as yatest_common

from contrib.ydb.tests.library.harness.kikimr_runner import (
    ensure_path_exists,
    get_unique_path_for_current_test,
)

from cloud.disk_manager.test.recipe.common import get_ydb_binary_path
from cloud.disk_manager.test.recipe.compute_launcher import ComputeLauncher
from cloud.disk_manager.test.recipe.disk_manager_launcher import DiskManagerLauncher
from cloud.disk_manager.test.recipe.metadata_service_launcher import (
    MetadataServiceLauncher,
)
from cloud.disk_manager.test.recipe.nbs_launcher import NbsLauncher
from cloud.disk_manager.test.recipe.s3_launcher import S3Launcher
from cloud.disk_manager.test.recipe.ydb_launcher import YDBLauncher

_logger = logging.getLogger(__file__)


def compute_checksum(file_path: Path) -> str:
    hash_sha256 = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            hash_sha256.update(chunk)

    return hash_sha256.hexdigest()


def part_key(number: int, compression: str = "lz4") -> str:
    key = f"part-{number:08d}.raw"
    if compression == "lz4":
        key += ".lz4"

    return key


def part_keys_stored_without_second(prefix: str) -> list[str]:
    """Objects that fail_second_part_proxy leaves under the prefix."""
    return [f"{prefix}/{part_key(number)}" for number in (1, 3)]


class _SnapshotExportTestSetup:

    class _Disk(NamedTuple):
        block_size: int
        blocks_count: int
        id: str

    def __init__(
        self,
        use_s3: bool,
        enable_backup: bool = False,
        snapshot_credentials=None,
        image_credentials=None,
    ):
        """Credentials enable export tasks, see ComputeLauncher."""
        self.use_s3 = use_s3
        self.services_stopped = False

        certs_dir = Path(yatest_common.source_path("cloud/blockstore/tests/certs"))
        self._root_certs_file = certs_dir / "server.crt"
        self._cert_file = certs_dir / "server.crt"
        self._cert_key_file = certs_dir / "server.key"

        ydb_binary_path = get_ydb_binary_path()
        nbs_binary_path = yatest_common.binary_path("cloud/blockstore/apps/server/nbsd")
        disk_agent_binary_path = yatest_common.binary_path("cloud/blockstore/apps/disk_agent/diskagentd")
        self.disk_manager_binary_path = yatest_common.binary_path("cloud/disk_manager/cmd/disk-manager/disk-manager")
        self.blockstore_client_binary_path = yatest_common.binary_path("cloud/blockstore/apps/client/blockstore-client")
        self.disk_manager_admin_binary_path = yatest_common.binary_path(
            "cloud/disk_manager/cmd/disk-manager-admin/disk-manager-admin"
        )

        self.working_dir = Path(
            get_unique_path_for_current_test(
                output_path=yatest_common.output_path(),
                sub_folder="snapshot_export",
            )
        )
        ensure_path_exists(str(self.working_dir))

        self.ydb = YDBLauncher(ydb_binary_path=ydb_binary_path)
        self.ydb.start()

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
            disk_agent_count=1,
        )
        self.nbs.start()

        self.metadata_service = MetadataServiceLauncher()
        self.metadata_service.start()

        self.s3 = None
        self.s3_credentials_file = None
        if self.use_s3:
            self.s3_credentials_file = self.working_dir / "s3_credentials.json"
            self.s3_credentials_file.write_text(json.dumps({"id": "test", "secret": "test"}))
            self.s3 = S3Launcher()
            self.s3.start()

        controlplane_config = ""
        dataplane_config = ""

        self.backup_s3 = None
        if enable_backup:
            self.backup_s3 = S3Launcher()
            self.backup_s3.start()
            self.backup_credentials = self.working_dir / "backup_credentials.json"
            self.backup_credentials.write_text(json.dumps({"id": "backup", "secret": "backup"}))
            self.backup_bucket = "snapshot-source-backups"
            self.backup_client = boto3.client(
                "s3",
                endpoint_url=f"http://localhost:{self.backup_s3.port}",
                region_name="ru-central1",
                aws_access_key_id="backup",
                aws_secret_access_key="backup",
            )
            self.backup_client.create_bucket(
                Bucket=self.backup_bucket,
                CreateBucketConfiguration={"LocationConstraint": "ru-central1"},
            )
            backup_config = f"""
SnapshotStorageBackupConfig {{
    S3Config {{
        Endpoint: "http://localhost:{self.backup_s3.port}"
        CredentialsFilePath: {json.dumps(str(self.backup_credentials))}
        Region: "ru-central1"
    }}
    S3Bucket: "{self.backup_bucket}"
    S3KeyPrefix: "source"
}}
"""
            controlplane_config += backup_config
            dataplane_config += backup_config
            # Required server protobuf fields remain inert. No snapshot
            # persistence config is present; service endpoints are unreachable.
            self.backup_export_config = self.working_dir / "backup_export_config.txt"
            self.backup_export_config.write_text(backup_config + '''
TasksConfig {}
LoggingConfig {}
MonitoringConfig { Revision: 1 Version: "test" }
AuthConfig { MetadataUrl: "http://localhost:1" }
PersistenceConfig { Endpoint: "localhost:1" Database: "/unavailable" }
''')

        self.compute = None
        if snapshot_credentials or image_credentials:
            self.compute = ComputeLauncher(snapshot_credentials, image_credentials)
            self.compute.start()
            # The controlplane schedules export tasks, the dataplane runs them.
            controlplane_config += "ExportConfig {}\n"
            # The default AUTO source would also need SnapshotStorageBackupConfig.
            # fail_second_part_proxy needs the second upload worker.
            dataplane_config += f"""
ExportConfig {{
    DiskServiceClientConfig {{
        Endpoint: "localhost:{self.compute.port}"
        Insecure: true
    }}
    SourceStorage: PRIMARY
    PartSize: {4 * 1024 * 1024}
    ReadWorkerCount: 4
    UploadWorkerCount: 2
    MaxRetries: 1
}}
"""

        common_parameters = dict(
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
            base_disk_id_prefix="base-",
            creation_and_deletion_allowed_only_for_disks_with_id_prefix="",
            disable_disk_registry_based_disks=True,
            with_nemesis=False,
            metadata_url=self.metadata_service.url,
        )

        self.controlplane_disk_manager = DiskManagerLauncher(
            **common_parameters,  # type: ignore
            is_dataplane=False,
            s3_port=self.s3.port if self.s3 is not None else None,
            backup_schedule_interval="1s" if enable_backup else None,
            extra_config=controlplane_config,
        )
        self.dataplane_disk_manager = DiskManagerLauncher(
            **common_parameters,  # type: ignore
            is_dataplane=True,
            dataplane_ydb_port=self.ydb.port,
            s3_port=self.s3.port if self.s3 is not None else None,
            s3_credentials_file=(str(self.s3_credentials_file) if self.s3_credentials_file is not None else None),
            extra_config=dataplane_config,
        )

        self.controlplane_disk_manager.start()
        self.dataplane_disk_manager.start()
        self.client_config_path = self.controlplane_disk_manager.client_config_file

        # The destination bucket is independent of the source storage config.
        # YDB-only sources have no source S3 configuration at all.
        self.destination_s3 = self.s3
        if self.destination_s3 is None:
            self.destination_s3 = S3Launcher()
            self.destination_s3.start()
        self.destination_endpoint = f"http://localhost:{self.destination_s3.port}"
        self.destination_credentials = self.working_dir / "destination_credentials.json"
        self.destination_credentials.write_text(
            json.dumps({"id": "destination-id", "secret": "destination-secret", "session_token": "temporary-token"})
        )
        self.destination_client = boto3.client(
            "s3",
            endpoint_url=self.destination_endpoint,
            region_name="destination-region",
            aws_access_key_id="destination-id",
            aws_secret_access_key="destination-secret",
            aws_session_token="temporary-token",
        )
        self.destination_bucket = "snapshot-exports"
        self.destination_client.create_bucket(
            Bucket=self.destination_bucket,
            CreateBucketConfiguration={"LocationConstraint": "destination-region"},
        )

    def __enter__(self):
        return self

    def stop_disk_services(self):
        if self.services_stopped:
            return
        self.controlplane_disk_manager.stop_daemon()
        self.dataplane_disk_manager.stop_daemon()
        self.metadata_service.stop_service()
        self.nbs.stop_service()
        self.ydb.stop_service()
        self.services_stopped = True

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop_disk_services()
        if self.compute is not None:
            self.compute.stop_service()
        if self.backup_s3 is not None:
            self.backup_s3.stop_service()
        if self.s3 is not None:
            self.s3.stop_service()
        else:
            self.destination_s3.stop_service()

    def _admin_command(self, server_config_path: str, *args: str) -> list[str]:
        return [
            self.disk_manager_admin_binary_path,
            "--config",
            self.client_config_path,
            "--server-config",
            server_config_path,
            *args,
        ]

    def admin(self, *args: str) -> str:
        return subprocess.check_output(
            self._admin_command(
                self.controlplane_disk_manager.config_file,
                *args,
            ),
        ).decode()

    def export_snapshot(self, snapshot_id: str, output_file: Path, *args: str):
        with open(output_file, "wb") as stdout:
            subprocess.check_call(
                [
                    self.disk_manager_admin_binary_path,
                    "--server-config",
                    self.dataplane_disk_manager.config_file,
                    "snapshots",
                    "export",
                    "--id",
                    snapshot_id,
                    *args,
                ],
                stdout=stdout,
            )

    def blockstore_client(self, *args: str) -> str:
        return subprocess.check_output(
            [
                self.blockstore_client_binary_path,
                *args,
                "--secure-port",
                str(self.nbs.port),
                "--skip-cert-verification",
            ],
        ).decode()

    def create_new_disk(self, disk_id: str, size: int) -> _Disk:
        _logger.info("Creating new disk with id %s, size %d", disk_id, size)
        self.admin(
            "disks",
            "create",
            "--cloud-id",
            "cloud",
            "--folder-id",
            "folder",
            "--zone-id",
            "zone-a",
            "--size",
            str(size),
            "--id",
            disk_id,
        )
        return self.get_disk(disk_id)

    def get_disk(self, disk_id: str) -> _Disk:
        output = self.admin("disks", "get", "--id", disk_id)
        disk_info = json.loads(output)
        return self._Disk(
            block_size=disk_info["block_size"],
            blocks_count=disk_info["blocks_count"],
            id=disk_info["id"],
        )

    def write_random_blocks(
        self,
        disk_id: str,
        start_block_index: int,
        blocks_count: int,
    ):
        disk = self.get_disk(disk_id)
        data_file = self.working_dir / (f"{disk_id}_{start_block_index}_{blocks_count}.bin")
        try:
            subprocess.check_call(
                [
                    "dd",
                    "if=/dev/urandom",
                    f"of={data_file}",
                    f"bs={disk.block_size}",
                    f"count={blocks_count}",
                    "status=none",
                ]
            )

            self.blockstore_client(
                "writeblocks",
                "--disk-id",
                disk_id,
                "--start-index",
                str(start_block_index),
                "--input",
                str(data_file),
            )
        finally:
            data_file.unlink(missing_ok=True)

    def create_snapshot(self, src_disk_id: str, snapshot_id: str):
        self.admin(
            "snapshots",
            "create",
            "--id",
            snapshot_id,
            "--zone-id",
            "zone-a",
            "--src-disk-id",
            src_disk_id,
            "--folder-id",
            "folder",
        )

    def checksum_disk(self, disk_id: str) -> str:
        data_file = self.working_dir / f"{disk_id}.raw"
        try:
            self.blockstore_client(
                "readblocks",
                "--disk-id",
                disk_id,
                "--start-index",
                "0",
                "--output",
                str(data_file),
                "--io-depth",
                "32",
                "--read-all",
            )
            return compute_checksum(data_file)
        finally:
            data_file.unlink(missing_ok=True)

    def export_snapshot_checksum(self, snapshot_id: str, file_name: str) -> str:
        output_file = self.working_dir / file_name
        self.export_snapshot(snapshot_id, output_file, "--read-workers", "4")
        return compute_checksum(output_file)

    def export_snapshot_partitions_checksum(
        self,
        snapshot_id: str,
        file_name: str,
        partition_count: int,
    ) -> str:
        output_file = self.working_dir / file_name
        output_file.unlink(missing_ok=True)

        with open(output_file, "wb") as output:
            for partition in range(1, partition_count + 1):
                partition_file = self.working_dir / (f"{file_name}.partition-{partition}")
                self.export_snapshot(
                    snapshot_id,
                    partition_file,
                    "--partition",
                    str(partition),
                    "--partition-count",
                    str(partition_count),
                    "--read-workers",
                    "4",
                )
                with open(partition_file, "rb") as partition_data:
                    for chunk in iter(lambda: partition_data.read(1024 * 1024), b""):
                        output.write(chunk)

        return compute_checksum(output_file)

    def s3_export_command(
        self,
        snapshot_id: str,
        prefix: str,
        endpoint=None,
        server_config=None,
        source_args=(),
        resource_group="snapshots",
        compression=None,
    ):
        compression_args = []
        if compression is not None:
            compression_args = ["--s3-compression", compression]

        return [
            self.disk_manager_admin_binary_path,
            "--server-config",
            str(server_config or self.dataplane_disk_manager.config_file),
            resource_group,
            "export",
            "--id",
            snapshot_id,
            "--s3-endpoint",
            endpoint or self.destination_endpoint,
            "--s3-bucket",
            self.destination_bucket,
            "--s3-credentials-file",
            str(self.destination_credentials),
            "--s3-prefix",
            prefix,
            "--s3-region",
            "destination-region",
            "--s3-part-size",
            "4MiB",
            "--s3-max-retries",
            "1",
            "--s3-request-timeout",
            "10s",
            # fail_second_part_proxy needs a second worker to store the other
            # parts while the second one is held.
            "--s3-upload-workers",
            "2",
            "--read-workers",
            "4",
        ] + compression_args + list(source_args)

    def export_snapshot_to_s3(
        self,
        snapshot_id: str,
        prefix: str,
        endpoint=None,
        check=True,
        server_config=None,
        source_args=(),
        resource_group="snapshots",
        compression=None,
    ):
        return subprocess.run(
            self.s3_export_command(
                snapshot_id, prefix, endpoint, server_config, source_args, resource_group, compression
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
            timeout=120,
        )

    def api_export_command(
        self,
        resource_group: str,
        resource_id: str,
        prefix: str,
        compute_task_id: str,
        endpoint=None,
    ):
        # Schedules export tasks through the Disk Manager API and waits for the
        # operation. Transfer settings come from the server's ExportConfig.
        return [
            self.disk_manager_admin_binary_path,
            "--config",
            self.client_config_path,
            resource_group,
            "export",
            "--async",
            "--wait",
            "--id",
            resource_id,
            "--folder-id",
            "folder",
            "--compute-task-id",
            compute_task_id,
            "--s3-endpoint",
            endpoint or self.destination_endpoint,
            "--s3-bucket",
            self.destination_bucket,
            "--s3-prefix",
            prefix,
            "--s3-region",
            "destination-region",
        ]

    def export_through_api(
        self,
        resource_group: str,
        resource_id: str,
        prefix: str,
        compute_task_id: str,
        endpoint=None,
        check=True,
    ):
        return subprocess.run(
            self.api_export_command(resource_group, resource_id, prefix, compute_task_id, endpoint),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
            timeout=180,
        )

    def wait_for_export_parts(self, expected: list[int]):
        """Waits until export tasks have confirmed exactly these parts in the
        task database."""

        def read_part_numbers(session):
            result_sets = session.transaction().execute(
                "select part_number from `disk_manager/recipe/tasks/export_parts` order by part_number",
                commit_tx=True,
            )
            return [row.part_number for row in result_sets[0].rows]

        with ydb.Driver(endpoint=f"localhost:{self.ydb.port}", database="/Root") as driver:
            driver.wait(timeout=100)
            with ydb.SessionPool(driver) as pool:
                deadline = time.monotonic() + 200
                while (parts := pool.retry_operation_sync(read_part_numbers)) != expected:
                    if time.monotonic() > deadline:
                        raise AssertionError(f"export_parts has parts {parts}, expected {expected}")
                    time.sleep(1)

    def backup_snapshot(self, snapshot_id: str):
        self.backup_resource("snapshots", snapshot_id)

    def backup_resource(self, resource_group: str, resource_id: str):
        self.admin(resource_group, "backup", "--id", resource_id)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if json.loads(self.admin(resource_group, "get", "--id", resource_id)).get("backup_completed"):
                return
            time.sleep(1)
        raise AssertionError(f"Backup of {resource_id} did not complete")

    def backup_fingerprint(self):
        objects = {}
        paginator = self.backup_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.backup_bucket):
            for item in page.get("Contents", []):
                key = item["Key"]
                response = self.backup_client.get_object(Bucket=self.backup_bucket, Key=key)
                with response["Body"] as body:
                    objects[key] = (hashlib.sha256(body.read()).hexdigest(), response["Metadata"])
        return objects

    def destination_keys(self, prefix: str):
        result = self.destination_client.list_objects_v2(Bucket=self.destination_bucket, Prefix=prefix)
        return [obj["Key"] for obj in result.get("Contents", [])]

    def verify_s3_backup(
        self,
        manifest_key: str,
        expected_checksum: str,
        disk_size: int,
        expected_prefix: str,
        compression: str = "lz4",
    ):
        response = self.destination_client.get_object(Bucket=self.destination_bucket, Key=manifest_key)
        assert response["ContentType"] == "application/json"
        assert "ContentEncoding" not in response
        with response["Body"] as body:
            manifest = json.loads(body.read())
        assert manifest["format_version"] == 1
        assert manifest["format"] == "partitioned-raw-image"
        assert manifest["compression"] == compression
        assert manifest["size"] == disk_size
        assert manifest["part_count"] == len(manifest["parts"]) == 3
        assert manifest["max_part_size"] == 4 * 1024 * 1024
        assert manifest["raw_data_interpretation"] == "plaintext"
        backup_prefix = manifest_key.removesuffix("manifest.json")
        assert backup_prefix == expected_prefix.strip("/") + "/"
        assert manifest_key == backup_prefix + "manifest.json"
        offset = 0
        checksum = hashlib.sha256()
        for number, part in enumerate(manifest["parts"], 1):
            assert part["number"] == number
            assert part["key"] == part_key(number, compression)
            assert part["offset"] == offset
            response = self.destination_client.get_object(
                Bucket=self.destination_bucket, Key=backup_prefix + part["key"]
            )
            assert response["ContentType"] == "application/octet-stream"
            assert "ContentEncoding" not in response
            with response["Body"] as body:
                stored = body.read()
            # stored_length and sha256 describe the object, offset and length
            # describe the raw image.
            assert len(stored) == part["stored_length"]
            assert hashlib.sha256(stored).hexdigest() == part["sha256"]
            data = stored
            if compression == "lz4":
                data = lz4.frame.decompress(stored)
            assert len(data) == part["length"] <= manifest["max_part_size"]
            checksum.update(data)
            offset += len(data)
        assert offset == disk_size
        assert checksum.hexdigest() == expected_checksum
        return manifest


# Longer than any test step: tests release held requests themselves and hit
# their own timeouts first.
PROXY_HOLD_TIMEOUT = 600

ACCESS_DENIED = b"<Error><Code>AccessDenied</Code><Message>injected</Message></Error>"


def _reply(request: BaseHTTPRequestHandler, status: int, body: bytes, headers=None):
    request.send_response(status)
    for key, value in (headers or {}).items():
        if key.lower() not in {"connection", "transfer-encoding", "content-length"}:
            request.send_header(key, value)
    request.send_header("Content-Length", str(len(body)))
    request.end_headers()
    request.wfile.write(body)


class _FailSecondPartProxy:
    """See fail_second_part_proxy."""

    def __init__(self, destination_endpoint: str, started, release, failures):
        self.endpoint = ""
        # Names of the objects stored by PUT requests, without the prefix.
        self.stored_keys = []
        # Access key IDs that signed the requests.
        self.access_key_ids = set()

        self._destination_endpoint = destination_endpoint
        self._started = started
        self._release = release
        self._rejections_left = failures
        self._lock = threading.Lock()
        self._others_stored = threading.Event()

    def handle(self, request: BaseHTTPRequestHandler):
        body = request.rfile.read(int(request.headers.get("Content-Length", "0")))
        key = request.path.split("?", 1)[0].rsplit("/", 1)[-1]
        credential = re.search(r"Credential=([^/]+)/", request.headers.get("Authorization", ""))
        if credential is not None:
            with self._lock:
                self.access_key_ids.add(credential.group(1))

        if request.command == "PUT" and key == part_key(2) and self._take_rejection():
            self._others_stored.wait(PROXY_HOLD_TIMEOUT)
            if self._started is not None:
                self._started.set()
                self._release.wait(PROXY_HOLD_TIMEOUT)
            _reply(request, 403, ACCESS_DENIED)
            return

        status, headers, response_body = self._forward(request, body)
        if request.command == "PUT" and status == 200:
            with self._lock:
                self.stored_keys.append(key)
                if {part_key(1), part_key(3)} <= set(self.stored_keys):
                    self._others_stored.set()
        _reply(request, status, response_body, headers)

    def _take_rejection(self) -> bool:
        with self._lock:
            if self._rejections_left == 0:
                return False
            if self._rejections_left is not None:
                self._rejections_left -= 1
            return True

    def _forward(self, request: BaseHTTPRequestHandler, body: bytes):
        forwarded = urllib.request.Request(
            self._destination_endpoint + request.path,
            data=body if request.command == "PUT" else None,
            headers={key: value for key, value in request.headers.items() if key.lower() != "host"},
            method=request.command,
        )
        try:
            response = urllib.request.urlopen(forwarded, timeout=10)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.status, response.headers, response.read()


@contextmanager
def fail_second_part_proxy(destination_endpoint: str, started=None, release=None, failures=None):
    """Forward requests to the destination S3 but reject PUTs of the second
    part with AccessDenied.

    Parts are uploaded concurrently in no particular order, so a rejection is
    held until the first and third parts are stored: the objects left in the
    destination then do not depend on timing. With started and release, a
    rejection also sets started and waits for release. With failures, only that
    many PUTs of the second part are rejected and later ones are forwarded.
    Part keys are the default lz4 ones.
    """
    proxy = _FailSecondPartProxy(destination_endpoint, started, release, failures)

    class Handler(BaseHTTPRequestHandler):
        def forward(self):
            proxy.handle(self)

        do_HEAD = forward
        do_PUT = forward

    port_manager = yatest_common.PortManager()
    server = ThreadingHTTPServer(("localhost", port_manager.get_port()), Handler)
    proxy.endpoint = f"http://localhost:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield proxy
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@pytest.mark.parametrize("use_s3", [False, True], ids=["ydb", "s3"])
def test_snapshot_export_downloads_snapshot_and_preserves_data(use_s3):
    with _SnapshotExportTestSetup(use_s3=use_s3) as setup:
        disk_size = 12 * 1024 * 1024
        disk_id = "export-source"
        base_snapshot_id = "export-base-snapshot"
        incremental_snapshot_id = "export-incremental-snapshot"

        disk = setup.create_new_disk(disk_id, disk_size)
        one_mib_blocks = 1024 * 1024 // disk.block_size

        setup.write_random_blocks(disk_id, 0, one_mib_blocks)
        setup.write_random_blocks(
            disk_id,
            disk.blocks_count - one_mib_blocks,
            one_mib_blocks,
        )
        base_checksum = setup.checksum_disk(disk_id)
        setup.create_snapshot(disk_id, base_snapshot_id)

        setup.write_random_blocks(disk_id, one_mib_blocks, one_mib_blocks)
        setup.write_random_blocks(
            disk_id,
            disk.blocks_count // 2,
            one_mib_blocks,
        )
        incremental_checksum = setup.checksum_disk(disk_id)
        assert incremental_checksum != base_checksum
        setup.create_snapshot(disk_id, incremental_snapshot_id)

        assert (
            setup.export_snapshot_checksum(
                base_snapshot_id,
                "base_snapshot.raw",
            )
            == base_checksum
        )
        assert (setup.working_dir / "base_snapshot.raw").stat().st_size == disk_size

        assert (
            setup.export_snapshot_checksum(
                incremental_snapshot_id,
                "incremental_snapshot.raw",
            )
            == incremental_checksum
        )
        assert (setup.working_dir / "incremental_snapshot.raw").stat().st_size == disk_size

        assert (
            setup.export_snapshot_partitions_checksum(
                incremental_snapshot_id,
                "incremental_snapshot_from_partitions.raw",
                partition_count=2,
            )
            == incremental_checksum
        )
        assert (setup.working_dir / "incremental_snapshot_from_partitions.raw").stat().st_size == disk_size

        backup_uuids = set()
        for snapshot_id, checksum in [
            (base_snapshot_id, base_checksum),
            (incremental_snapshot_id, incremental_checksum),
            (incremental_snapshot_id, incremental_checksum),
        ]:
            result = setup.export_snapshot_to_s3(snapshot_id, "successful")
            assert result.stdout == b""
            keys = setup.destination_keys("successful/")
            assert len(keys) == 4
            manifest_keys = [key for key in keys if key.endswith("manifest.json")]
            assert len(manifest_keys) == 1
            assert manifest_keys[0].encode() in result.stderr
            manifest = setup.verify_s3_backup(manifest_keys[0], checksum, disk_size, "successful")
            assert manifest["snapshot_id"] == snapshot_id
            assert manifest["backup_uuid"] not in backup_uuids
            backup_uuids.add(manifest["backup_uuid"])
        assert len(setup.destination_keys("successful/")) == 4

        result = setup.export_snapshot_to_s3(incremental_snapshot_id, "uncompressed", compression="none")
        assert result.stdout == b""
        assert len(setup.destination_keys("uncompressed/")) == 4
        setup.verify_s3_backup(
            "uncompressed/manifest.json",
            incremental_checksum,
            disk_size,
            "uncompressed",
            compression="none",
        )

        with fail_second_part_proxy(setup.destination_endpoint) as proxy:
            result = setup.export_snapshot_to_s3(
                incremental_snapshot_id,
                "failed",
                endpoint=proxy.endpoint,
                check=False,
            )
        assert result.returncode != 0
        assert result.stdout == b""
        assert b"part 2/3" in result.stderr
        assert setup.destination_keys("failed/") == part_keys_stored_without_second("failed")


@pytest.mark.parametrize("use_s3", [False, True], ids=["ydb", "s3"])
def test_snapshot_export_reads_real_backup_without_disk_services(use_s3):
    with _SnapshotExportTestSetup(use_s3=use_s3, enable_backup=True) as setup:
        disk_size = 12 * 1024 * 1024
        disk_id = "backup-export-source"
        base_id = "backup-export-base"
        incremental_id = "backup-export-incremental"
        disk = setup.create_new_disk(disk_id, disk_size)
        mib_blocks = 1024 * 1024 // disk.block_size
        setup.write_random_blocks(disk_id, 0, mib_blocks)
        setup.write_random_blocks(disk_id, disk.blocks_count - mib_blocks, mib_blocks)
        base_checksum = setup.checksum_disk(disk_id)
        setup.create_snapshot(disk_id, base_id)
        setup.backup_snapshot(base_id)
        setup.write_random_blocks(disk_id, 2 * mib_blocks, mib_blocks)
        incremental_checksum = setup.checksum_disk(disk_id)
        assert incremental_checksum != base_checksum
        setup.create_snapshot(disk_id, incremental_id)
        setup.backup_snapshot(incremental_id)

        original_source = setup.backup_fingerprint()
        assert original_source
        # The backup bucket and destination remain available, disk services do not.
        setup.stop_disk_services()
        source_args = ("--source=backup",)
        for snapshot_id, checksum in [(base_id, base_checksum), (incremental_id, incremental_checksum)]:
            prefix = f"backup-success/{snapshot_id}"
            result = setup.export_snapshot_to_s3(
                snapshot_id,
                prefix,
                server_config=setup.backup_export_config,
                source_args=source_args,
            )
            assert result.stdout == b""
            keys = setup.destination_keys(prefix)
            manifests = [key for key in keys if key.endswith("manifest.json")]
            assert len(keys) == 4 and len(manifests) == 1
            manifest = setup.verify_s3_backup(manifests[0], checksum, disk_size, prefix)
            assert manifest["snapshot_id"] == snapshot_id
            assert manifest["encryption_mode"] == "NO_ENCRYPTION"

        # The same backup source supports stdout and chunk-aligned partitions.
        output_file = setup.working_dir / "backup_partitioned.raw"
        with output_file.open("wb") as output:
            for partition in [1, 2]:
                subprocess.check_call(
                    [
                        setup.disk_manager_admin_binary_path,
                        "--server-config",
                        str(setup.backup_export_config),
                        "snapshots",
                        "export",
                        "--id",
                        incremental_id,
                        *source_args,
                        "--partition",
                        str(partition),
                        "--partition-count=2",
                    ],
                    stdout=output,
                )
        assert compute_checksum(output_file) == incremental_checksum

        for snapshot_id, args in [
            ("missing", source_args),
        ]:
            result = setup.export_snapshot_to_s3(
                snapshot_id,
                "backup-missing",
                check=False,
                server_config=setup.backup_export_config,
                source_args=args,
            )
            assert result.returncode != 0
        assert setup.destination_keys("backup-missing/") == []

        with fail_second_part_proxy(setup.destination_endpoint) as proxy:
            result = setup.export_snapshot_to_s3(
                incremental_id,
                "backup-failed",
                endpoint=proxy.endpoint,
                check=False,
                server_config=setup.backup_export_config,
                source_args=source_args,
            )
        assert result.returncode != 0
        assert setup.destination_keys("backup-failed/") == part_keys_stored_without_second("backup-failed")

        started, release = threading.Event(), threading.Event()
        with fail_second_part_proxy(setup.destination_endpoint, started, release) as proxy:
            process = subprocess.Popen(
                setup.s3_export_command(
                    incremental_id,
                    "backup-cancelled",
                    proxy.endpoint,
                    setup.backup_export_config,
                    source_args,
                ),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                assert started.wait(timeout=30), "Export did not reach the second part"
                process.send_signal(signal.SIGTERM)
                stdout, _ = process.communicate(timeout=30)
                assert process.returncode != 0
                assert stdout == b""
            finally:
                release.set()
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=10)
        assert setup.destination_keys("backup-cancelled/") == part_keys_stored_without_second("backup-cancelled")
        assert setup.backup_fingerprint() == original_source


@pytest.mark.parametrize("use_s3", [False, True], ids=["ydb", "s3"])
def test_image_export_reads_own_data_and_real_backup_without_disk_services(use_s3):
    with _SnapshotExportTestSetup(use_s3=use_s3, enable_backup=True) as setup:
        disk_size = 12 * 1024 * 1024
        disk_id = "image-export-source"
        base_id = "image-export-base"
        incremental_id = "image-export-incremental"
        disk_image_id = "image-export-from-disk"
        snapshot_image_id = "image-export-from-incremental"
        disk = setup.create_new_disk(disk_id, disk_size)
        mib_blocks = 1024 * 1024 // disk.block_size
        setup.write_random_blocks(disk_id, 0, mib_blocks)
        setup.write_random_blocks(disk_id, disk.blocks_count - mib_blocks, mib_blocks)
        base_checksum = setup.checksum_disk(disk_id)
        setup.create_snapshot(disk_id, base_id)
        setup.admin(
            "images",
            "create",
            "--id",
            disk_image_id,
            "--src-disk-id",
            disk_id,
            "--src-disk-zone-id=zone-a",
            "--folder-id=folder",
        )

        setup.write_random_blocks(disk_id, 2 * mib_blocks, mib_blocks)
        incremental_checksum = setup.checksum_disk(disk_id)
        assert incremental_checksum != base_checksum
        setup.create_snapshot(disk_id, incremental_id)
        setup.admin(
            "images",
            "create",
            "--id",
            snapshot_image_id,
            "--src-snapshot-id",
            incremental_id,
            "--folder-id=folder",
        )
        images = [(disk_image_id, base_checksum), (snapshot_image_id, incremental_checksum)]
        for image_id, checksum in images:
            # Default source addresses the image's own dataplane snapshot.
            prefix = f"image-direct/{image_id}"
            result = setup.export_snapshot_to_s3(image_id, prefix, resource_group="images")
            assert result.stdout == b""
            manifests = [key for key in setup.destination_keys(prefix) if key.endswith("manifest.json")]
            assert len(manifests) == 1
            manifest = setup.verify_s3_backup(manifests[0], checksum, disk_size, prefix)
            assert manifest["snapshot_id"] == image_id
            setup.backup_resource("images", image_id)

        original_source = setup.backup_fingerprint()
        assert f"source/images/{snapshot_image_id}/meta.json" in original_source
        assert not any(key.startswith("source/snapshots/") for key in original_source)
        setup.stop_disk_services()
        source_args = ("--source=backup",)
        for image_id, checksum in images:
            prefix = f"image-backup/{image_id}"
            backup_uuids = set()
            for _ in range(2):
                result = setup.export_snapshot_to_s3(
                    image_id,
                    prefix,
                    server_config=setup.backup_export_config,
                    source_args=source_args,
                    resource_group="images",
                )
                assert result.stdout == b""
                keys = setup.destination_keys(prefix)
                manifests = [key for key in keys if key.endswith("manifest.json")]
                assert len(keys) == 4 and len(manifests) == 1
                assert manifests[0].encode() in result.stderr
                manifest = setup.verify_s3_backup(manifests[0], checksum, disk_size, prefix)
                assert manifest["snapshot_id"] == image_id
                assert manifest["encryption_mode"] == "NO_ENCRYPTION"
                assert manifest["backup_uuid"] not in backup_uuids
                backup_uuids.add(manifest["backup_uuid"])
            assert len(setup.destination_keys(prefix)) == 4

        result = setup.export_snapshot_to_s3(
            "missing-image",
            "image-missing",
            check=False,
            server_config=setup.backup_export_config,
            source_args=source_args,
            resource_group="images",
        )
        assert result.returncode != 0
        assert setup.destination_keys("image-missing/") == []

        with fail_second_part_proxy(setup.destination_endpoint) as proxy:
            result = setup.export_snapshot_to_s3(
                snapshot_image_id,
                "image-failed",
                endpoint=proxy.endpoint,
                check=False,
                server_config=setup.backup_export_config,
                source_args=source_args,
                resource_group="images",
            )
        assert result.returncode != 0
        assert setup.destination_keys("image-failed/") == part_keys_stored_without_second("image-failed")

        started, release = threading.Event(), threading.Event()
        with fail_second_part_proxy(setup.destination_endpoint, started, release) as proxy:
            process = subprocess.Popen(
                setup.s3_export_command(
                    snapshot_image_id,
                    "image-cancelled",
                    proxy.endpoint,
                    setup.backup_export_config,
                    source_args,
                    resource_group="images",
                ),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                assert started.wait(timeout=30), "Image export did not reach the second part"
                process.send_signal(signal.SIGTERM)
                stdout, _ = process.communicate(timeout=30)
                assert process.returncode != 0 and stdout == b""
            finally:
                release.set()
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=10)
        assert setup.destination_keys("image-cancelled/") == part_keys_stored_without_second("image-cancelled")
        assert setup.backup_fingerprint() == original_source


def parse_api_export_output(stdout: bytes) -> tuple[str, dict]:
    """Operation ID and ExportResponse printed by export --async --wait."""
    operation, response = stdout.decode().splitlines()
    return operation.removeprefix("Operation: "), json.loads(response)


@pytest.mark.parametrize("use_s3", [False, True], ids=["ydb", "s3"])
def test_export_tasks_use_compute_credentials_and_resume_after_restart(use_s3):
    snapshot_id = "task-export-snapshot"
    image_id = "task-export-image"
    with _SnapshotExportTestSetup(
        use_s3=use_s3,
        snapshot_credentials={snapshot_id: ("snapshot-key", "snapshot-secret")},
        image_credentials={image_id: ("image-key", "image-secret")},
    ) as setup:
        disk_size = 12 * 1024 * 1024
        disk_id = "task-export-source"
        disk = setup.create_new_disk(disk_id, disk_size)
        mib_blocks = 1024 * 1024 // disk.block_size
        setup.write_random_blocks(disk_id, 0, mib_blocks)
        setup.write_random_blocks(disk_id, disk.blocks_count - mib_blocks, mib_blocks)
        checksum = setup.checksum_disk(disk_id)
        setup.create_snapshot(disk_id, snapshot_id)
        setup.admin("images", "create", "--id", image_id, "--src-snapshot-id", snapshot_id, "--folder-id=folder")

        for resource_group, resource_id in [("snapshots", snapshot_id), ("images", image_id)]:
            prefix = f"task-success/{resource_id}"
            compute_task_id = f"success-{resource_id}"
            result = setup.export_through_api(resource_group, resource_id, prefix, compute_task_id)
            operation_id, response = parse_api_export_output(result.stdout)
            assert response == {"bucket": setup.destination_bucket, "manifest_key": f"{prefix}/manifest.json"}
            assert len(setup.destination_keys(f"{prefix}/")) == 4
            manifest = setup.verify_s3_backup(response["manifest_key"], checksum, disk_size, prefix)
            assert manifest["snapshot_id"] == resource_id
            # Repeating the Compute task returns its operation instead of
            # exporting again.
            result = setup.export_through_api(resource_group, resource_id, prefix, compute_task_id)
            assert parse_api_export_output(result.stdout) == (operation_id, response)
            setup.wait_for_export_parts([])

        # A rejected part fails the task. Stored parts stay in the bucket, their
        # confirmations are removed from the task database.
        with fail_second_part_proxy(setup.destination_endpoint) as proxy:
            result = setup.export_through_api(
                "images",
                image_id,
                "task-failed",
                "failed-image",
                endpoint=proxy.endpoint,
                check=False,
            )
        assert result.returncode != 0
        assert setup.destination_keys("task-failed/") == part_keys_stored_without_second("task-failed")
        # Destination credentials come from Compute.
        assert proxy.access_key_ids == {"image-key"}
        setup.wait_for_export_parts([])

        # The dataplane dies with the first and third parts confirmed and the
        # second one in flight. After the restart the task uploads only the
        # missing part. The held request is released only in the end, so no
        # dataplane ever gets its answer.
        started, release = threading.Event(), threading.Event()
        with fail_second_part_proxy(setup.destination_endpoint, started, release, failures=1) as proxy:
            process = subprocess.Popen(
                setup.api_export_command("snapshots", snapshot_id, "task-resumed", "resumed-snapshot", proxy.endpoint),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                assert started.wait(timeout=60), "Export did not reach the second part"
                setup.wait_for_export_parts([1, 3])
                setup.dataplane_disk_manager.kill_daemon()
                setup.dataplane_disk_manager.start()
                stdout, stderr = process.communicate(timeout=180)
                assert process.returncode == 0, stderr.decode()
            finally:
                release.set()
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=10)
        _, response = parse_api_export_output(stdout)
        assert response["manifest_key"] == "task-resumed/manifest.json"
        assert sorted(proxy.stored_keys) == sorted([part_key(1), part_key(2), part_key(3), "manifest.json"])
        assert proxy.access_key_ids == {"snapshot-key"}
        manifest = setup.verify_s3_backup(response["manifest_key"], checksum, disk_size, "task-resumed")
        assert manifest["snapshot_id"] == snapshot_id
        setup.wait_for_export_parts([])


def _restore_query(setup, query):
    payload = json.dumps({
        "query": query,
        "database": "/Root",
        "action": "execute-query",
        "syntax": "yql_v1",
        "transaction_mode": "serializable-read-write",
        "limit_rows": 10000,
        "base64": False,
    }).encode()
    url = (
        f"http://localhost:{setup.ydb.mon_port}/"
        "viewer/json/query?schema=multi&base64=false"
    )
    request = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        result = json.load(response)
    assert not result.get("error"), result
    assert not result.get("issues"), result
    tables = result.get("result", [])
    if not tables:
        return []
    columns = [column["name"] for column in tables[0]["columns"]]
    return [dict(zip(columns, row)) for row in (tables[0].get("rows") or [])]


def _restore_backup_config(setup):
    return f"""
RestoreBackupConfig {{
    S3Config {{
        Endpoint: "http://localhost:{setup.backup_s3.port}"
        CredentialsFilePath: {json.dumps(str(setup.backup_credentials))}
        Region: "ru-central1"
    }}
    S3Bucket: "{setup.backup_bucket}"
    S3KeyPrefix: "source"
}}
RestoreSnapshotsDataplaneDataInflightLimit: 2
RestoreSnapshotDataBatchSize: 1
"""


def test_restore_snapshots_dataplane_data():
    with _SnapshotExportTestSetup(use_s3=True, enable_backup=True) as setup:
        disk_size = 12 * 1024 * 1024
        source_disk = "restore-source"
        disk = setup.create_new_disk(source_disk, disk_size)
        mib_blocks = 1024 * 1024 // disk.block_size
        # Partly filled chunks compress; the final chunk remains zero.
        setup.write_random_blocks(source_disk, 0, mib_blocks)
        expected = {}
        for index in range(6):
            snapshot_id = f"restore-snapshot-{index}"
            setup.write_random_blocks(
                source_disk, 4 * mib_blocks + index, 1,
            )
            expected[snapshot_id] = setup.checksum_disk(source_disk)
            setup.create_snapshot(source_disk, snapshot_id)
            setup.backup_snapshot(snapshot_id)

        image_id = "restore-image"
        setup.admin(
            "images", "create", "--id", image_id,
            "--src-snapshot-id", "restore-snapshot-0",
            "--folder-id", "folder",
        )
        setup.admin("images", "backup", "--id", image_id)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            image = json.loads(setup.admin("images", "get", "--id", image_id))
            if image.get("backup_completed"):
                break
            time.sleep(1)
        else:
            raise AssertionError("Image backup did not complete")
        expected[image_id] = expected["restore-snapshot-0"]
        fingerprint = setup.backup_fingerprint()

        # Restore into fresh tables; keep normal S3 payloads available.
        setup.controlplane_disk_manager.stop_daemon()
        setup.dataplane_disk_manager.stop_daemon()
        config = Path(setup.dataplane_disk_manager.config_file)
        content = config.read_text()
        content = content.replace(
            "DataplaneConfig: <",
            "DataplaneConfig: <\n" + _restore_backup_config(setup),
            1,
        )
        content = content.replace(
            "SnapshotConfig: <",
            'SnapshotConfig: <\nStorageFolder: "snapshot_restored"',
            1,
        )
        config.write_text(content)
        subprocess.check_call([
            yatest_common.binary_path(
                "cloud/disk_manager/cmd/disk-manager-init-db/"
                "disk-manager-init-db"
            ),
            "--config", str(config),
        ])
        setup.dataplane_disk_manager.start()
        assert _restore_query(
            setup, "select * from `snapshot_restored/snapshots`;",
        ) == []
        command = setup._admin_command(
            str(config), "private", "schedule-restore-snapshots-dataplane-data",
        )
        output = subprocess.check_output(
            command + ["--sync"], timeout=180,
        ).decode()
        assert output.startswith("Task: "), output

        snapshots = _restore_query(
            setup, "select id from `snapshot_restored/snapshots`;",
        )
        assert {row["id"] for row in snapshots} == set(expected)
        refs = _restore_query(
            setup,
            'select chunk_id, referer from `snapshot_restored/chunk_blobs` '
            'where referer != "";',
        )
        counts = {}
        for row in refs:
            counts[row["chunk_id"]] = counts.get(row["chunk_id"], 0) + 1
        assert max(counts.values()) > 1, counts
        aggregates = _restore_query(
            setup,
            'select chunk_id, refcnt, checksum, compression '
            'from `snapshot_restored/chunk_blobs` where referer = "";',
        )
        aggregates.sort(key=lambda row: row["chunk_id"])
        assert len(aggregates) == len(counts)
        assert any(row["compression"] for row in aggregates)
        for row in aggregates:
            assert int(row["refcnt"]) == counts[row["chunk_id"]]
            metadata = setup.backup_client.head_object(
                Bucket=setup.backup_bucket,
                Key=f'source/chunks/{row["chunk_id"]}',
            )["Metadata"]
            assert int(row["checksum"]) == int(metadata["checksum"])
            assert row["compression"] == metadata.get("compression", "")

        # A second master skips existing snapshots and replays finalization.
        subprocess.check_output(command + ["--sync"], timeout=180)
        replayed = _restore_query(
            setup,
            'select chunk_id, refcnt, checksum, compression '
            'from `snapshot_restored/chunk_blobs` where referer = "";',
        )
        replayed.sort(key=lambda row: row["chunk_id"])
        assert replayed == aggregates
        assert setup.backup_fingerprint() == fingerprint
        setup.controlplane_disk_manager.start()
        for snapshot_id, checksum in expected.items():
            restored_disk = f"disk-from-{snapshot_id}"
            source_flag = (
                "--src-image-id" if snapshot_id == image_id
                else "--src-snapshot-id"
            )
            setup.admin(
                "disks", "create", "--id", restored_disk,
                "--cloud-id", "cloud", "--folder-id", "folder",
                "--zone-id", "zone-a", "--size", str(disk_size),
                source_flag, snapshot_id,
            )
            assert setup.checksum_disk(restored_disk) == checksum


@pytest.mark.parametrize("with_writable_backup", [False, True])
def test_transfer_from_multiple_backup_s3s(with_writable_backup):
    with _SnapshotExportTestSetup(use_s3=True, enable_backup=True) as setup:
        size = 12 * 1024 * 1024
        source = "multi-backup-source"
        snapshot = "multi-backup-snapshot"
        destination = "multi-backup-destination"
        disk = setup.create_new_disk(source, size)
        setup.write_random_blocks(source, 0, 1024 * 1024 // disk.block_size)
        setup.write_random_blocks(source, 4 * 1024 * 1024 // disk.block_size, 1)
        expected = setup.checksum_disk(source)
        setup.create_snapshot(source, snapshot)
        setup.backup_snapshot(snapshot)
        setup.create_new_disk(destination, size)

        # Split objects between backup buckets so neither alone suffices.
        objects = setup.backup_fingerprint()
        buckets = ["restore-backup-first", "restore-backup-second"]
        for bucket in buckets:
            setup.backup_client.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={
                    "LocationConstraint": "ru-central1",
                },
            )

        assert len(objects) >= 4, objects
        for index, key in enumerate(sorted(objects)):
            setup.backup_client.copy_object(
                Bucket=buckets[index % 2],
                Key=key.replace("source/", "restore/", 1),
                CopySource={"Bucket": setup.backup_bucket, "Key": key},
            )

        setup.dataplane_disk_manager.stop_daemon()
        config = Path(setup.dataplane_disk_manager.config_file)
        original = config.read_text()
        if not with_writable_backup:
            # Exercise registration without a writable backup configuration.
            start = original.index("SnapshotStorageBackupConfig {")
            original = original[:start]

        # Poison the writable source: selecting it would make the task fail.
        setup.backup_client.put_object(
            Bucket=setup.backup_bucket,
            Key=f"source/snapshots/{source}/{snapshot}/meta.json",
            Body=b"invalid metadata",
        )
        for bucket in buckets:
            original += f"""
ReadOnlySnapshotStorageBackupConfigs {{
    S3Config {{
        Endpoint: "http://localhost:{setup.backup_s3.port}"
        CredentialsFilePath: {json.dumps(str(setup.backup_credentials))}
        Region: "ru-central1"
    }}
    S3Bucket: "{bucket}"
    S3KeyPrefix: "restore"
}}
"""
        config.write_text(original)
        setup.dataplane_disk_manager.start()
        command = setup._admin_command(
            str(config),
            "private",
            "schedule-transfer-from-backup-to-disk-task",
            "--zone-id", "zone-a", "--id", destination,
            "--src-snapshot-id", snapshot,
        )
        output = subprocess.check_output(command, timeout=30).decode()
        assert output.startswith("Task: "), output
        task_id = output.strip().removeprefix("Task: ")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            task = json.loads(setup.admin("tasks", "get", "--id", task_id))
            if task["status"] in ("finished", "cancelled"):
                assert task["status"] == "finished", task
                assert not task["error_message"], task
                break

            time.sleep(1)
        else:
            raise AssertionError(f"Restore task did not finish: {task}")

        assert setup.checksum_disk(destination) == expected
