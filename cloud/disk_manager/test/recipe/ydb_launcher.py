import os
import time

from cloud.tasks.test.common.processes import register_process, kill_processes
from contrib.ydb.public.api.protos.draft.ydb_tablet_pb2 import ExecuteTabletMiniKQLRequest
from contrib.ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from contrib.ydb.tests.library.harness.kikimr_cluster import kikimr_cluster_factory
from contrib.ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator

SERVICE_NAME = "ydb"
LARGE_FILESYSTEM_PATHS_LIMIT = 20000


class YDBLauncher:

    def __init__(self, ydb_binary_path, large_filesystem_test=False):
        dynamic_storage_pools = [
            dict(name="dynamic_storage_pool:1", kind="rot", pdisk_user_kind=0),
            dict(name="dynamic_storage_pool:2", kind="ssd", pdisk_user_kind=0),
            dict(name="dynamic_storage_pool:3", kind="rotencrypted", pdisk_user_kind=0),
            dict(name="dynamic_storage_pool:4", kind="ssdencrypted", pdisk_user_kind=0),
        ]
        self.__configurator = KikimrConfigGenerator(
            binary_paths=[ydb_binary_path],
            erasure=None,
            static_pdisk_size=64 * 2**30,
            dynamic_storage_pools=dynamic_storage_pools,
            use_in_memory_pdisks=True,
            enable_public_api_external_blobs=True)

        self.__cluster = kikimr_cluster_factory(configurator=self.__configurator)
        self.__dynamic_storage_pools = dynamic_storage_pools
        self.__large_filesystem_test = large_filesystem_test

    def start(self):
        # Make ydbd use the harness-allocated PGWire port; otherwise its default
        # port 5432 may collide with a dynamically allocated monitoring port.
        os.environ["YDB_ALLOCATE_PGWIRE_PORT"] = "true"
        self.__cluster.start()
        for kimimr_node in list(self.__cluster.nodes.values()):
            register_process(SERVICE_NAME, kimimr_node.pid)
        if self.__large_filesystem_test:
            self.__increase_paths_limit()

    def __increase_paths_limit(self):
        scheme_shard_id = self.__configurator.domains_txt.Domain[0].SchemeRoot
        request = ExecuteTabletMiniKQLRequest()
        request.tablet_id = scheme_shard_id
        request.program = f"""(
            (let key '('('PathId (Uint64 '1))))
            (let paths '('PathsLimit (Uint64 '{LARGE_FILESYSTEM_PATHS_LIMIT})))
            (let ret (AsList (UpdateRow 'SubDomains key '(paths))))
            (return ret)
        )"""
        print("Updating SchemeShard paths limit", flush=True)
        response = self.client.tablet_service.ExecuteTabletMiniKQL(request, timeout=30)
        print(f"SchemeShard paths limit update status: {response.status}", flush=True)
        if response.status != StatusIds.SUCCESS:
            raise RuntimeError(f"failed to increase SchemeShard paths limit: {response}")
        print("Restarting SchemeShard", flush=True)
        self.client.tablet_kill(scheme_shard_id, assert_success=True)

        domain_path = "/" + self.__configurator.domains_txt.Domain[0].Name
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            print("Checking SchemeShard paths limit", flush=True)
            response = self.client.describe(domain_path, "")
            if response.PathDescription.DomainDescription.PathsLimit == LARGE_FILESYSTEM_PATHS_LIMIT:
                return
            time.sleep(1)
        raise RuntimeError("SchemeShard paths limit did not take effect")

    @staticmethod
    def stop():
        kill_processes(SERVICE_NAME)

    def stop_service(self):
        self.__cluster.stop()

    @property
    def port(self):
        return list(self.__cluster.nodes.values())[0].port

    @property
    def mon_port(self):
        return list(self.__cluster.nodes.values())[0].mon_port

    @property
    def domains_txt(self):
        return self.__cluster.config.domains_txt

    @property
    def names_txt(self):
        return self.__cluster.config.names_txt

    @property
    def dynamic_storage_pools(self):
        return self.__dynamic_storage_pools

    @property
    def client(self):
        return self.__cluster.client

    @property
    def domain(self):
        return self.__configurator.domains_txt.Domain[0].Name
