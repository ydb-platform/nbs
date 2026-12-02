import json
import os

from cloud.storage.core.tools.common.python.daemon import Daemon
from cloud.tasks.test.common.processes import register_process, kill_processes
from contrib.ydb.tests.library.harness.kikimr_runner import get_unique_path_for_current_test, ensure_path_exists
import contrib.ydb.tests.library.common.yatest_common as yatest_common

SERVICE_NAME = "compute"


def _export_credentials_config(resource_field, credentials):
    return "".join(
        f"""
ExportCredentials {{
    {resource_field}: {json.dumps(resource_id)}
    Credentials {{
        access_key_id: {json.dumps(access_key_id)}
        secret_access_key: {json.dumps(secret_access_key)}
    }}
}}
"""
        for resource_id, (access_key_id, secret_access_key) in credentials.items()
    )


class ComputeServer(Daemon):

    def __init__(self, port, working_dir, config_file=None):
        command = [yatest_common.binary_path(
            "cloud/disk_manager/test/mocks/compute/compute-mock")]
        if config_file is None:
            command += ["--port", str(port)]
        else:
            command += ["--config", config_file]
        super(ComputeServer, self).__init__(
            commands=[command],
            cwd=working_dir,
            service_name=SERVICE_NAME)


class ComputeLauncher:

    def __init__(self, snapshot_credentials=None, image_credentials=None):
        """snapshot_credentials and image_credentials map a resource ID to the
        (access_key_id, secret_access_key) pair that GetExportCredentials
        returns for it.
        """
        self.__port_manager = yatest_common.PortManager()
        self.__port = self.__port_manager.get_port()

        working_dir = get_unique_path_for_current_test(
            output_path=yatest_common.output_path(),
            sub_folder=""
        )
        ensure_path_exists(working_dir)

        config_file = None
        if snapshot_credentials or image_credentials:
            config_file = os.path.join(working_dir, "compute_config.txt")
            with open(config_file, "w") as f:
                f.write(f'ListenAddress: "localhost:{self.__port}"\n')
                f.write(_export_credentials_config("SnapshotId", snapshot_credentials or {}))
                f.write(_export_credentials_config("ImageId", image_credentials or {}))

        self.__daemon = ComputeServer(self.__port, working_dir, config_file)

    def start(self):
        self.__daemon.start()
        register_process(SERVICE_NAME, self.__daemon.pid)

    @staticmethod
    def stop():
        kill_processes(SERVICE_NAME)

    def stop_service(self):
        self.__daemon.stop()

    @property
    def port(self):
        return self.__port
