import argparse
import os

import yatest.common as common

from library.python.testing.recipe import declare_recipe, set_env

from cloud.filestore.tests.python.lib.client import FilestoreCliClient, create_endpoint


def env_with_index(env, index):
    if index == 0:
        return env

    return "{}__{}".format(env, index)


# expected production setup settings
DEFAULT_VHOST_FRONTEND_QUEUE_COUNT = 8
VHOST_PRIORITY_QUEUE_COUNT = 1


def start(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--filesystem", action="store", default="nfs_share")
    parser.add_argument("--socket-path", action="store", default="/tmp")
    parser.add_argument("--socket-prefix", action="store", default="test.vhost")
    parser.add_argument("--mount-seqno", action="store", default=0)
    # None means that the shard count is not specified, which is not the same
    # as an explicit zero
    parser.add_argument("--shard-count", action="store", default=None, type=int)
    parser.add_argument("--blocks-count", action="store", default=None, type=int)
    parser.add_argument("--fast-shard-count", action="store", default=None, type=int)
    parser.add_argument("--fast-shard-storage-kind", action="store", default=None)
    parser.add_argument("--read-only", action="store_true", default=False)
    parser.add_argument("--verbose", action="store_true", default=False)
    parser.add_argument("--endpoint-count", action="store", default=1, type=int)
    parser.add_argument(
        "--vhost-queue-count",
        action="store",
        default=DEFAULT_VHOST_FRONTEND_QUEUE_COUNT + VHOST_PRIORITY_QUEUE_COUNT,
        type=int)
    args = parser.parse_args(argv)

    port = os.getenv("NFS_SERVER_PORT")
    vhost_port = os.getenv("NFS_VHOST_PORT")

    # Create filestore
    client_path = common.binary_path(
        "cloud/filestore/apps/client/filestore-client")

    client = FilestoreCliClient(
        client_path,
        port,
        vhost_port=vhost_port,
        verbose=args.verbose,
        cwd=common.output_path())

    create_args = {
        "shard_count": args.shard_count,
        "fast_shard_count": args.fast_shard_count,
        "fast_shard_storage_kind": args.fast_shard_storage_kind,
    }
    if args.blocks_count is not None:
        create_args["blk_count"] = args.blocks_count

    client.create(args.filesystem, "test_cloud", "test_folder", **create_args)
    set_env("NFS_FILESYSTEM", args.filesystem)

    set_env("NFS_VHOST_SOCKET_COUNT", str(args.endpoint_count))
    set_env("FILESTORE_SHARD_COUNT", str(args.shard_count or 0))
    for i in range(args.endpoint_count):
        socket = create_endpoint(
            client,
            args.filesystem,
            args.socket_path,
            args.socket_prefix,
            os.getenv("NFS_VHOST_ENDPOINT_STORAGE_DIR", None),
            args.mount_seqno,
            args.read_only,
            client_id=f"localhost@{i}",
            vhost_queue_count=args.vhost_queue_count)

        set_env(env_with_index("NFS_VHOST_SOCKET", i), socket)


def stop(argv):
    vhost_port = os.getenv("NFS_VHOST_PORT")
    endpoint_count = int(os.getenv("NFS_VHOST_SOCKET_COUNT"))
    for i in range(endpoint_count):
        socket = os.getenv(env_with_index("NFS_VHOST_SOCKET", i))

        if not vhost_port or not socket or not os.path.exists(socket):
            return

        client_path = common.binary_path(
            "cloud/filestore/apps/client/filestore-client")

        client = FilestoreCliClient(
            client_path, port=None,
            vhost_port=vhost_port,
            verbose=True,
            cwd=common.output_path())
        client.stop_endpoint(socket)


if __name__ == "__main__":
    declare_recipe(start, stop)
