import base64
import json
import logging
import os
import re
import tempfile
import time
import uuid

import yatest.common as common

import contrib.ydb.tests.library.common.yatest_common as yatest_common
from contrib.ydb.tests.library.harness.daemon import Daemon

from cloud.storage.core.tests.common import process_recipe_err_files

from cloud.filestore.tests.python.lib.client import FilestoreCliClient, daemon_log_files
from cloud.filestore.tests.python.lib.common import flush_logs
import cloud.filestore.tools.testing.profile_log.common as profile

BLOCK_SIZE = 4 * 1024
BLOCKS_COUNT = 1000


def __init_test():
    port = os.getenv("NFS_SERVER_PORT")
    binary_path = common.binary_path("cloud/filestore/apps/client/filestore-client")
    client = FilestoreCliClient(binary_path, port, cwd=common.output_path())

    results_path = common.output_path() + "/results.txt"
    return client, results_path


def __process_stat(node):
    def d(k):
        if k in node:
            del node[k]

    d("ATime")
    d("MTime")
    d("CTime")
    d("ShardNodeName")

    return node


def __exec_ls(client, *args):
    output = str(client.ls(*args, "--json"), 'utf-8')
    nodes: list = json.loads(output)['content']

    for node in nodes:
        __process_stat(node)

    return json.dumps(nodes, indent=4).encode('utf-8')


def __create_multitablet_fs(client, fs_id, shard_ids):
    out = b""
    for shard_id in shard_ids:
        out += client.create(
            shard_id, "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT
        )

    out += client.create(
        fs_id, "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT
    )

    for i, shard_id in enumerate(shard_ids):
        out += client.execute_action(
            "configureasshard",
            {
                "FileSystemId": shard_id,
                "ShardNo": i + 1,
                "MainFileSystemId": fs_id
            },
        )

    out += client.execute_action(
        "configureshards",
        {
            "FileSystemId": fs_id,
            "ShardFileSystemIds": shard_ids,
        },
    )

    return out


def test_create_destroy():
    client, results_path = __init_test()

    out = client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    out += client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_create_mkdir_ls_destroy():
    client, results_path = __init_test()

    out = client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    client.mkdir("fs0", "/aaa")
    client.mkdir("fs0", "/bbb")

    out += __exec_ls(client, "fs0", "/")
    out += client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_create_mkdir_ls_write_destroy():
    client, results_path = __init_test()

    out = client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    client.mkdir("fs0", "/aaa")
    client.touch("fs0", "/first")
    out += __exec_ls(client, "fs0", "/")
    out += client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_list_filestores():
    client, results_path = __init_test()

    out = client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    out += client.create("fs1", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    out += client.create("fs2", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    out += client.create("fs3", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    out += ",".join(client.list_filestores()).encode()

    out += client.destroy("fs3")
    out += client.destroy("fs2")
    out += client.destroy("fs1")
    out += client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_describe_sessions():
    client, results_path = __init_test()

    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    # creating a bunch of sessions
    client.create_session("fs0", "session0", "client0")
    client.create_session("fs0", "session1", "client1")
    client.reset_session(
        "fs0",
        "session0",
        "client0",
        "some session state".encode("utf-8"))
    client.reset_session(
        "fs0",
        "session1",
        "client1",
        "another session state".encode("utf-8"))

    out = client.execute_action("describesessions", {"FileSystemId": "fs0"})
    sessions = json.loads(out)

    client.destroy_session("fs0", "session0", "client0")
    client.destroy_session("fs0", "session1", "client1")
    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        json.dump(sessions, results_file, indent=4)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_stat():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.mkdir("fs0", "/aaa")
    out = client.stat("fs0", "/aaa")
    stat = json.loads(out)
    del stat["ATime"]
    del stat["MTime"]
    del stat["CTime"]

    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        json.dump(stat, results_file, indent=4)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_ls():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    out = client.ls("fs0", "/")
    client.mkdir("fs0", "/aaa")
    out += client.ls("fs0", "/")
    out += client.ls("fs0", "/aaa")
    client.mkdir("fs0", "/bbb")
    client.touch("fs0", "/first")
    node_id = json.loads(client.stat("fs0", "/first"))["Id"]
    client.set_node_attr(
        "fs0", node_id, "--uid", 10, "--gid", 20, "--size", 123, "--mode", 221
    )
    out += client.ls("fs0", "/")
    # replace timestamps with a constant value
    out = re.sub(
        rb"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)",
        b"1970-01-01T00:00:00Z",
        out,
    )
    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_ls_max_bytes():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    for i in range(200):
        client.touch("fs0", f"/file_{i:03d}")

    out = client.ls("fs0", "/", "--max-bytes", "10", "--limit", "1")
    out += client.ls("fs0", "/", "--max-bytes", "100", "--limit", "10")
    out += client.ls("fs0", "/", "--max-bytes", "1", "--all")

    # replace timestamps with a constant value
    out = re.sub(
        rb"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)",
        b"1970-01-01T00:00:00Z",
        out,
    )

    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_find():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    client.mkdir("fs0", "/a0")
    client.mkdir("fs0", "/a0/b0")
    client.mkdir("fs0", "/a0/b0/c0")
    client.mkdir("fs0", "/a0/b0/c0_0")
    client.mkdir("fs0", "/a0/b0/c0_1")
    client.mkdir("fs0", "/a1")
    client.mkdir("fs0", "/a1/b1")
    client.mkdir("fs0", "/a1/b1_0")
    client.mkdir("fs0", "/a1/b1/c1")
    client.touch("fs0", "/a0/b0/f0.txt")
    client.touch("fs0", "/a0/b0/c0_0/f1.txt")
    client.touch("fs0", "/a1/b1/c1/f2.txt")
    client.touch("fs0", "/a1/f3.txt")
    client.touch("fs0", "/a1/f4.txt")
    client.touch("fs0", "/a0/f5.txt")
    client.touch("fs0", "/a1/g1.txt")
    client.touch("fs0", "/a1/g2.txt")
    client.touch("fs0", "/a0/g3.txt")
    out = client.find("fs0", depth=2)
    out += client.find("fs0", depth=2, glob="f*.txt")

    a1_node_id = json.loads(client.stat("fs0", "/a1"))["Id"]
    out += client.find("fs0", depth=3, root_node_id=a1_node_id)

    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def __write_some_data(client, fs_id, path, data):
    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("data for %s" % path)
        f.write(":: actual data: %s" % data)

    client.write(fs_id, path, "--data", data_file)


def __fill_fs(client, fs_id):
    client.mkdir(fs_id, "/a0")
    client.mkdir(fs_id, "/a0/b0")
    client.mkdir(fs_id, "/a0/b0/c0")
    client.mkdir(fs_id, "/a0/b0/c0_0")
    client.mkdir(fs_id, "/a0/b0/c0_1")
    client.mkdir(fs_id, "/a1")
    client.mkdir(fs_id, "/a1/b1")
    client.mkdir(fs_id, "/a1/b1_0")
    client.mkdir(fs_id, "/a1/b1/c1")
    client.mkdir(fs_id, "/a1/b1/c2")
    client.mkdir(fs_id, "/a1/b1/c2/d1")
    client.mkdir(fs_id, "/a1/b1/c2/d2")
    client.touch(fs_id, "/a1/b1/c2/d2/x.txt")
    client.mkdir(fs_id, "/a1/b1/c2/d3")
    client.touch(fs_id, "/a0/b0/f0.txt")
    client.touch(fs_id, "/a0/b0/c0_0/f1.txt")
    __write_some_data(client, fs_id, "/a0/b0/c0_0/f1.txt", "aaaa")
    client.touch(fs_id, "/a1/b1/c1/f2.txt")
    client.touch(fs_id, "/a1/f3.txt")
    __write_some_data(client, fs_id, "/a1/f3.txt", "ccc ccc ccc")
    client.touch(fs_id, "/a1/f4.txt")
    client.touch(fs_id, "/a0/f5.txt")
    __write_some_data(client, fs_id, "/a0/f5.txt", "bbbbbbbbb")
    __write_some_data(client, fs_id, "/a0/f6.txt", "123123123123")
    client.touch(fs_id, "/a1/g1.txt")
    client.touch(fs_id, "/a1/g2.txt")
    client.touch(fs_id, "/a0/g3.txt")


def test_diff():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.create("fs1", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    __fill_fs(client, "fs0")
    __fill_fs(client, "fs1")
    client.rm("fs0", "/a1/b1/c2/d1", "-r")
    client.rm("fs0", "/a1/b1/c2/d2/x.txt")
    client.rm("fs0", "/a1/b1/c2/d2", "-r")
    client.rm("fs0", "/a1/b1/c2/d3", "-r")
    client.rm("fs0", "/a1/b1/c2", "-r")
    client.rm("fs1", "/a1/f3.txt")
    client.mv("fs1", "/a0/f6.txt", "/a1/b1/f6_moved.txt")
    __write_some_data(client, "fs1", "/a1/g1.txt", "zzzzzzzzzzzzzzz")
    __write_some_data(client, "fs1", "/a0/b0/c0_0/f1.txt", "AAAA")
    out = client.diff("fs0", "fs1")
    client.destroy("fs0")
    client.destroy("fs1")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_rm():
    client, results_path = __init_test()
    client.create("fs", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    client.mkdir("fs", "/a")
    client.mkdir("fs", "/a/b")
    client.touch("fs", "/a/b/c.txt")
    client.touch("fs", "/a/b/d.txt")

    # remove by path
    out = __exec_ls(client, "fs", "/a/b")
    out += client.rm("fs", "/a/b/c.txt")

    # remove by parentId + name
    out += __exec_ls(client, "fs", "/a/b")
    node_id = json.loads(client.stat("fs", "/a/b"))["Id"]
    out += client.rm("fs", "d.txt", "--node", str(node_id))
    out += __exec_ls(client, "fs", "/a/b")

    # remove a directory
    out += __exec_ls(client, "fs", "/a")
    out += client.rm("fs", "/a/b", "-r")
    out += __exec_ls(client, "fs", "/a")

    client.destroy("fs")
    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_write_ls_rm_ls():
    client, results_path = __init_test()

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("some data")

    out = client.create(
        "fs0",
        "test_cloud",
        "test_folder",
        BLOCK_SIZE,
        BLOCKS_COUNT)

    out += client.ls("fs0", "/")
    client.write("fs0", "/xxx", "--data", data_file)
    out += __exec_ls(client, "fs0", "/")
    out += client.rm("fs0", "/xxx")
    out += __exec_ls(client, "fs0", "/")

    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_read_write_by_node_id():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("0123456789")

    # create the file by path, then write/read it by node id
    client.touch("fs0", "/file")
    node_id = json.loads(client.stat("fs0", "/file"))["Id"]

    client.write("fs0", None, "--data", data_file, node=node_id)

    # read back by node id and by path - must be identical
    out = client.read("fs0", None, "--length", "10", node=node_id) + b"\n"
    out += client.read("fs0", "/file", "--length", "10") + b"\n"

    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_set_node_attr():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.mkdir("fs0", "/aaa")

    out = client.stat("fs0", "/aaa")
    stat = json.loads(out)
    node_id = stat["Id"]
    uid = 1
    gid = 1
    size = 123
    mode = 221
    atime = stat["ATime"] - 1
    mtime = stat["MTime"] - 1
    ctime = stat["CTime"] - 1

    client.set_node_attr(
        "fs0", node_id,
        "--uid", uid,
        "--gid", gid,
        "--size", size,
        "--mode", mode,
        "--atime", atime,
        "--mtime", mtime,
        "--ctime", ctime)

    out = client.stat("fs0", "/aaa")
    stat = json.loads(out)

    client.destroy("fs0")

    assert uid == stat["Uid"]
    assert gid == stat["Gid"]
    assert size == stat["Size"]
    assert mode == stat["Mode"]
    assert atime == stat["ATime"]
    assert mtime == stat["MTime"]
    assert ctime == stat["CTime"]


def test_set_node_attr_quota_id():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.mkdir("fs0", "/aaa")

    out = client.stat("fs0", "/aaa")
    stat = json.loads(out)
    node_id = stat["Id"]
    result = json.dumps(__process_stat(stat))
    result += "\n"

    quota = json.loads(
        client.set_quota("fs0", "quota", 1024 * 1024 * 1024, 100))["Quota"]
    client.set_node_attr("fs0", node_id, "--quota-id", quota["QuotaId"])

    out = client.stat("fs0", "/aaa")
    stat = json.loads(out)
    result += json.dumps(__process_stat(stat))
    result += "\n"

    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        results_file.write(result)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_quotas():
    client, _ = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    quota = json.loads(client.set_quota("fs0", "quota", 1024, 10))["Quota"]
    assert quota["Name"] == "quota"
    assert quota["QuotaId"] != 0
    assert int(quota["MaxBytes"]) == 1024

    # same name: the limits are replaced, the id stays
    updated = json.loads(client.set_quota("fs0", "quota", 2048, 20))["Quota"]
    assert updated["QuotaId"] == quota["QuotaId"]

    quotas = json.loads(client.list_quotas("fs0")).get("Quotas", [])
    assert len(quotas) == 1
    assert quotas[0]["Name"] == "quota"
    assert int(quotas[0]["MaxBytes"]) == 2048
    assert int(quotas[0]["MaxNodes"]) == 20

    client.delete_quota("fs0", "quota")
    assert json.loads(client.list_quotas("fs0")).get("Quotas", []) == []

    client.destroy("fs0")


def test_partial_set_node_attr():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.mkdir("fs0", "/aaa")
    client.touch("fs0", "/aaa/bbb")

    out = client.stat("fs0", "/aaa/bbb")
    stat = json.loads(out)
    node_id = stat["Id"]
    uid = 1
    gid = 1

    client.set_node_attr(
        "fs0", node_id,
        "--uid", uid,
        "--gid", gid,
        "--size", 123)

    out = client.stat("fs0", "/aaa/bbb")
    stat = json.loads(out)

    assert uid == stat["Uid"]
    assert gid == stat["Gid"]
    gid = 2
    client.set_node_attr(
        "fs0", node_id,
        "--gid", gid)
    out = client.stat("fs0", "/aaa/bbb")
    new_stat = json.loads(out)

    client.destroy("fs0")

    assert gid == new_stat["Gid"]
    assert stat["Uid"] == new_stat["Uid"]
    assert stat["Size"] == new_stat["Size"]
    assert stat["Mode"] == new_stat["Mode"]


def test_node_xattrs():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.touch("fs0", "/file")
    node_id = json.loads(client.stat("fs0", "/file"))["Id"]

    def xattr_value(attr):
        return base64.b64decode(attr["ValueBase64"]).decode("utf-8")

    client.set_node_xattr("fs0", node_id, "user.attr1", "value1")
    attr = json.loads(client.get_node_xattr("fs0", node_id, "user.attr1"))
    assert attr["Name"] == "user.attr1"
    assert xattr_value(attr) == "value1"

    client.set_node_xattr("fs0", node_id, "user.attr2", "value2", "--create")
    listing = json.loads(client.list_node_xattr("fs0", node_id))
    assert sorted(listing["Names"]) == ["user.attr1", "user.attr2"]
    values = [
        base64.b64decode(v).decode("utf-8")
        for v in listing["ValuesBase64"]
    ]
    assert sorted(values) == ["value1", "value2"]

    client.set_node_xattr("fs0", node_id, "user.attr1", "value3", "--replace")
    attr = json.loads(client.get_node_xattr("fs0", node_id, "user.attr1"))
    assert xattr_value(attr) == "value3"

    client.remove_node_xattr("fs0", node_id, "user.attr1")
    listing = json.loads(client.list_node_xattr("fs0", node_id))
    assert listing["Names"] == ["user.attr2"]

    # creating an existing attribute must fail
    failed = False
    try:
        client.set_node_xattr("fs0", node_id, "user.attr2", "x", "--create")
    except Exception:
        failed = True
    assert failed

    # reading a removed attribute must fail
    failed = False
    try:
        client.get_node_xattr("fs0", node_id, "user.attr1")
    except Exception:
        failed = True
    assert failed

    client.destroy("fs0")


def test_locks():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)
    client.touch("fs0", "/locked")

    # every command runs its own session, so a lock it acquires dies with
    # that session - each call below checks one API round trip

    client.acquire_lock("fs0", "/locked", 1)
    client.acquire_lock("fs0", "/locked", 1, "--lock-type", "shared")
    client.acquire_lock(
        "fs0", "/locked", 1,
        "--lock-origin", "flock",
        "--pid", 100)
    client.acquire_lock(
        "fs0", "/locked", 1,
        "--offset", 4096,
        "--length", 4096)

    res = json.loads(client.test_lock("fs0", "/locked", 2))
    assert res["Compatible"] is True

    res = json.loads(
        client.test_lock("fs0", "/locked", 2, "--lock-type", "shared"))
    assert res["Compatible"] is True

    client.release_lock("fs0", "/locked", 1)
    client.release_lock("fs0", "/locked", 1, "--offset", 4096)

    # locking a directory must fail
    client.mkdir("fs0", "/dir")
    failed = False
    try:
        client.acquire_lock("fs0", "/dir", 1)
    except Exception:
        failed = True
    assert failed

    client.destroy("fs0")


def test_resize():
    client, results_path = __init_test()
    out = client.create(
        "fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT
    )

    out += client.resize("fs0", 2 * BLOCKS_COUNT)

    try:
        client.resize("fs0", BLOCKS_COUNT)
    except Exception:
        out += b'resize failed as expected'

    out += client.resize("fs0", BLOCKS_COUNT, force=True)
    out += client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_multitablet_ls():
    client, results_path = __init_test()

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("some data")

    out = __create_multitablet_fs(client, "fs0", ["fs0-shard"])

    client.write("fs0", "/xxx", "--data", data_file)
    out += __exec_ls(client, "fs0", "/")
    out += __exec_ls(client, "fs0", "/", "--disable-multitablet-forwarding")

    client.destroy("fs0")
    client.destroy("fs0-shard")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_multitablet_findgarbage():
    client, results_path = __init_test()

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("some data")

    big_data_file = os.path.join(common.output_path(), "big_data.txt")
    with open(big_data_file, "w") as f:
        for i in range(1024):
            f.write("some big data %s\n" % i)

    fs_id = "fs0"
    shard1_id = fs_id + "-shard1"
    shard2_id = fs_id + "-shard2"

    out = __create_multitablet_fs(client, fs_id, [shard1_id, shard2_id])

    # let's generate multiple "pages" for listing
    for i in range(100):
        client.write(fs_id, "/xxx%s" % i, "--data", data_file)
    client.write(shard1_id, "/garbage1_1", "--data", data_file)
    client.write(shard2_id, "/garbage2_1", "--data", data_file)
    client.write(shard2_id, "/garbage2_2", "--data", data_file)
    client.write(shard2_id, "/garbage2_3", "--data", big_data_file)
    # TODO: teach the client to fetch shard list by itself
    out += client.find_garbage(
        fs_id, [shard1_id, shard2_id], page_size=1024
    )
    client.destroy(fs_id)
    client.destroy(shard1_id)
    client.destroy(shard2_id)

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_multitablet_findgarbage_in_leader():
    client, results_path = __init_test()

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("some data")

    fs_id = "fs0"
    shard1_id = fs_id + "-shard1"
    out = __create_multitablet_fs(client, fs_id, [shard1_id])

    client.touch(fs_id, "/a")

    shard_ls = json.loads(str(client.ls(shard1_id, "/", "--json"), "utf-8"))[
        "content"
    ]
    for file in shard_ls:
        client.rm(shard1_id, f"/{file['Name']}")

    find_garbage_result = client.find_garbage(
        fs_id,
        [shard1_id],
        page_size=1024,
        find_in_shards=False,
        find_in_leader=True,
    )
    # replace uuids with a constant value to make the test deterministic
    find_garbage_result = re.sub(
        rb"([0-9a-f]{1,8}-[0-9a-f]{1,8}-[0-9a-f]{1,8}-[0-9a-f]{1,8})",
        b"01234567-89abcdef-01234567-89abcdef",
        find_garbage_result,
    )
    out += find_garbage_result

    client.destroy(fs_id)
    client.destroy(shard1_id)

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    ret = common.canonical_file(results_path, local=True)
    return ret


def __parse_dump_nodes(out):
    # returns a list of tablets, {node id: size} for each of them
    tablets = []
    for line in out.decode("utf-8").splitlines():
        kind, *fields = line.split("\t")
        if kind == "T":
            tablets.append({"id": fields[0], "sizes": {}})
            assert int(fields[1]) == BLOCK_SIZE
        elif kind == "S":
            tablets[-1]["stats"] = json.loads(fields[0])["Stats"]
        elif kind == "N":
            node_id = int(fields[0])
            assert node_id not in tablets[-1]["sizes"]
            tablets[-1]["sizes"][node_id] = int(fields[1])
        elif kind == "E":
            sizes = tablets[-1]["sizes"].values()
            assert fields[0] == tablets[-1]["id"]
            tablets[-1]["status"] = fields[1]
            tablets[-1]["nodes"] = int(fields[2])
            assert int(fields[3]) == len(sizes)
            assert int(fields[4]) == sum(sizes)
            tablets[-1]["blocks"] = int(fields[5])
        else:
            assert False, line
    return tablets


def __write_files(client, fs_id, sizes):
    # returns {node id: size}
    result = {}
    for path, size in sizes.items():
        data_file = os.path.join(common.output_path(), "data.txt")
        with open(data_file, "w") as f:
            f.write("x" * size)
        client.write(fs_id, path, "--data", data_file)
        stat = json.loads(client.stat(fs_id, path))
        result[int(stat["Id"])] = size
    return result


def test_dump_nodes():
    client, _ = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    client.mkdir("fs0", "/a")
    client.mkdir("fs0", "/a/b")
    client.mkdir("fs0", "/empty")
    sizes = {"/f": 1, "/a/f": BLOCK_SIZE, "/a/b/f": 40 * BLOCK_SIZE + 1}
    # several pages of the listing
    sizes.update({"/a/b/f%s" % i: i + 1 for i in range(20)})
    expected = __write_files(client, "fs0", sizes)
    client.ln("fs0", "/link", "--symlink", "/f")

    tablets = __parse_dump_nodes(
        client.dump_nodes("fs0", "--page-size", 16, "--delay-ms", 0))

    assert len(tablets) == 1
    assert tablets[0]["id"] == "fs0"
    assert tablets[0]["status"] == "listed"
    assert tablets[0]["sizes"] == expected
    # 3 directories and a symlink
    assert tablets[0]["nodes"] == len(expected) + 4
    stats = tablets[0]["stats"]
    assert int(stats["UsedNodesCount"]) == tablets[0]["nodes"]
    # the symlink takes one block
    assert tablets[0]["blocks"] == 1 + sum(
        (x + BLOCK_SIZE - 1) // BLOCK_SIZE for x in expected.values())
    assert int(stats["UsedBlocksCount"]) == tablets[0]["blocks"]

    client.destroy("fs0")


def test_multitablet_dump_nodes():
    client, _ = __init_test()

    shard_ids = ["fs0-shard1", "fs0-shard2"]
    __create_multitablet_fs(client, "fs0", shard_ids)
    client.mkdir("fs0", "/a")
    expected = __write_files(
        client,
        "fs0",
        {"/a/f%s" % i: i * BLOCK_SIZE + 1 for i in range(20)})

    tablets = __parse_dump_nodes(
        client.dump_nodes("fs0", "--page-size", 100, "--delay-ms", 0))

    assert [x["id"] for x in tablets] == ["fs0"] + shard_ids
    # the main tablet has the directory tree, but no data
    assert tablets[0]["status"] == "nodata"
    assert not tablets[0]["sizes"]

    actual = {}
    for tablet in tablets[1:]:
        assert tablet["nodes"] == int(tablet["stats"].get("UsedNodesCount", 0))
        assert not actual.keys() & tablet["sizes"].keys()
        actual.update(tablet["sizes"])
    assert actual == expected

    # only the given shard is dumped
    for shard_id, expected_tablet in zip(shard_ids, tablets[1:]):
        shard_tablets = __parse_dump_nodes(
            client.dump_nodes(shard_id, "--page-size", 100, "--delay-ms", 0))
        assert len(shard_tablets) == 1
        for key in ("id", "status", "sizes", "nodes", "blocks"):
            assert shard_tablets[0][key] == expected_tablet[key]

    client.destroy("fs0")
    for shard_id in shard_ids:
        client.destroy(shard_id)


def test_large_file():
    TiB = 1024 * 1024 * 1024 * 1024

    data_file = os.path.join(common.output_path(), "data.txt")
    with open(data_file, "w") as f:
        f.write("some data")

    client, results_path = __init_test()
    client.create(
        "fs0",
        "test_cloud",
        "test_folder",
        BLOCK_SIZE,
        TiB // BLOCK_SIZE)
    client.mkdir("fs0", "/aaa")
    client.touch("fs0", "/aaa/bbb")

    out = client.stat("fs0", "/aaa/bbb")
    stat = json.loads(out)
    node_id = stat["Id"]
    result = json.dumps(__process_stat(stat))
    result += "\n"

    client.write("fs0", "/aaa/bbb", "--data", data_file)

    client.set_node_attr("fs0", node_id, "--size", str(TiB))
    result += client.read("fs0", "/aaa/bbb", "--length", "9").decode("utf8")
    result += "\n"

    out = client.stat("fs0", "/aaa/bbb")
    stat = json.loads(out)
    assert stat["Size"] == TiB
    result += json.dumps(__process_stat(stat))
    result += "\n"

    client.set_node_attr("fs0", node_id, "--size", "1024")
    result += client.read("fs0", "/aaa/bbb", "--length", "0").decode("utf8")
    result += "\n"

    out = client.stat("fs0", "/aaa/bbb")
    new_stat = json.loads(out)
    assert stat["Size"] == TiB
    result += json.dumps(__process_stat(new_stat))
    result += "\n"
    result += client.read("fs0", "/aaa/bbb", "--length", "0").decode("utf8")
    result += "\n"

    client.rm("fs0", "/aaa/bbb")

    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        results_file.write(result)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_forced_compaction():
    data_file = os.path.join(common.output_path(), "data.txt")
    chunk_size = 128 * 1024
    chunk = []
    for i in range(chunk_size):
        chunk.append("a")
    chunk_str = "".join(chunk)
    with open(data_file, "w") as f:
        f.write(chunk_str)

    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder")

    for i in range(128):
        client.write(
            "fs0",
            "/aaa",
            "--data", data_file,
            "--offset", str(i * chunk_size))

    result = client.forced_compaction("fs0").decode("utf8")

    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        results_file.write(result)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_io_telemetry():
    client, results_path = __init_test()

    small_data_file = os.path.join(common.output_path(), "small_data.txt")
    with open(small_data_file, "w") as f:
        f.write("some data")

    def write_block(block_no, f):
        c = chr(ord('a') + block_no % (ord('z') - ord('a') + 1))
        f.write(c * 4096)

    medium_chunk_block_count = 4
    medium_chunk_size = medium_chunk_block_count * 4096
    medium_data_files = []
    for i in range(3):
        medium_data_file = os.path.join(
            common.output_path(),
            "medium_data_%s.txt" % i)
        with open(medium_data_file, "w") as f:
            for block_no in range(medium_chunk_block_count):
                write_block(block_no + i * medium_chunk_block_count, f)
        medium_data_files.append(medium_data_file)

    large_data_file = os.path.join(common.output_path(), "large_data.txt")
    with open(large_data_file, "w") as f:
        for block_no in range(32):
            write_block(block_no, f)

    fs_id = "test_profile_log_io_requests"

    client.create(
        fs_id,
        "test_cloud",
        "test_folder",
        BLOCK_SIZE,
        BLOCKS_COUNT)

    client.write(
        fs_id,
        "/small",
        "--data", small_data_file,
        "--client-id", "client0")
    for i in range(len(medium_data_files)):
        client.write(
            fs_id,
            "/medium",
            "--data", medium_data_files[i],
            "--offset", str(i * medium_chunk_size),
            "--client-id", "client0")
    client.write(
        fs_id,
        "/large",
        "--data", large_data_file,
        "--client-id", "client0")
    out = __exec_ls(client, fs_id, "/").decode("utf-8")
    out += "\nread_size=%s\n" % len(client.read(
        fs_id, "/small", "--length", str(4 * 1024), "--client-id", "client0"))
    for i in range(3):
        out += "read_size=%s\n" % len(client.read(
            fs_id,
            "/medium",
            "--length", str(medium_chunk_size),
            "--offset", str(i * medium_chunk_size),
            "--client-id", "client0"))
    out += "read_size=%s\n" % len(client.read(
        fs_id, "/large", "--length", str(128 * 1024), "--client-id", "client0"))

    client.destroy(fs_id)

    flush_logs()

    profile_tool_bin_path = common.binary_path(
        "cloud/filestore/tools/analytics/profile_tool/filestore-profile-tool"
    )
    profile_log_events = profile.get_profile_log_events(
        profile_tool_bin_path, common.output_path("nfs-profile.log"), fs_id
    )

    #
    # Profile log is flushed => tracks should be flushed as well, their dump
    # interval is the same.
    #

    probes = {
        "ReadData": 0,
        "DescribeData": 0,
        "ReadBlobs": 0,
        "WriteData": 0,
        "GenerateBlobIds": 0,
        "WriteBlobs": 0,
        "AddData": 0,
    }

    with open(common.output_path("filestore-server.err")) as err:
        for line in err.readlines():
            parts = line.rstrip().split(" ", maxsplit=4)
            if len(parts) < 4:
                # we expect that line has the following format
                # <time> <component> <severity> <message>
                continue
            component = parts[1]
            message = parts[3]
            if component == ":NFS_TRACE":
                track = ""
                try:
                    track = json.loads(message)
                except json.JSONDecodeError:
                    logging.warning(
                        "failed to deserialize message to JSON: %s" % message)
                    continue
                for probe in track:
                    if len(probe) < 3:
                        continue

                    probe_name = probe[2]
                    if probe_name in probes:
                        probes[probe_name] += 1

    #
    # Printing profile events and probe info into our canonical results file.
    #

    with open(results_path, "w") as results_file:
        results_file.write(out)

        io_events = ["ReadData", "DescribeData", "WriteData", "AddData"]

        lines = []
        for event in profile_log_events:
            if event.request_type not in io_events:
                continue
            try:
                del event.body["handle"]
                lines.append("%s\t%s\n" % (event.request_type, event.body))
            except Exception as e:
                logging.error("failed to process event: %s" % event.body)
                raise e

        lines.sort()
        for line in lines:
            results_file.write(line)

        probe_list = sorted([(k, v > 0) for k, v in probes.items()])
        results_file.write("%s\n" % probe_list)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_symlink_non_utf8_path():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    non_utf8_target = os.fsdecode(b"\xff\xfe\x80\x81")
    client.ln("fs0", "/non_utf8_link", "--symlink", non_utf8_target)

    stat = json.loads(client.stat("fs0", "/non_utf8_link"))
    del stat["ATime"]
    del stat["MTime"]
    del stat["CTime"]

    client.destroy("fs0")

    with open(results_path, "w") as results_file:
        json.dump(stat, results_file, indent=4)

    ret = common.canonical_file(results_path, local=True)
    return ret


def test_readlink():
    client, results_path = __init_test()
    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    target = "/some/target/path"
    client.ln("fs0", "/mylink", "--symlink", target)

    out = client.readlink("fs0", path="/mylink")

    node_id = json.loads(client.stat("fs0", "/mylink"))["Id"]
    out += client.readlink("fs0", node=node_id)

    client.destroy("fs0")

    with open(results_path, "wb") as results_file:
        results_file.write(out)

    return common.canonical_file(results_path, local=True)


def test_client_should_not_crash_on_shutdown_while_listing_endpoints():
    port_manager = yatest_common.PortManager()
    # We need a free port with no listener so the request gets stuck
    free_port = port_manager.get_port()

    binary_path = common.binary_path("cloud/filestore/apps/client/filestore-client")

    cmd = [
        binary_path, "listendpoints",
        "--verbose", "trace",
        "--server-address", "localhost",
        "--server-port", str(free_port),
    ]

    cwd = common.output_path()
    log_files = daemon_log_files(
        prefix="filestore-client-%s" % uuid.uuid4(),
        cwd=cwd,
    )

    daemon = Daemon(
        cmd,
        cwd=cwd,
        timeout=60,
        **log_files,
    )
    daemon.start()

    time.sleep(10)

    # Stop filestore-client to cancel the in-flight request and potentially
    # trigger a crash
    try:
        daemon.stop()
    except Exception:
        pass

    assert 1 == daemon.daemon.exit_code

    # Check that there are no sanitizer errors
    errors = process_recipe_err_files(log_files["stderr_file"])
    if errors:
        raise RuntimeError("Recipe found errors in the log files: " + "\n".join(errors))


def test_should_destroy_with_confirmation():
    client, _ = __init_test()

    client.create("fs0", "test_cloud", "test_folder", BLOCK_SIZE, BLOCKS_COUNT)

    binary_path = common.binary_path("cloud/filestore/apps/client/filestore-client")
    cmd = [
        binary_path, "destroy",
        "--filesystem", "fs0",
        "--server-address", "localhost",
        "--server-port", os.getenv("NFS_SERVER_PORT"),
    ]

    with tempfile.NamedTemporaryFile(mode="w+") as confirmation:
        confirmation.write("not-fs0")
        confirmation.flush()
        confirmation.seek(0)

        result = common.execute(cmd, stdin=confirmation, check_exit_code=False)

    assert result.returncode != 0

    # a failed confirmation should leave the filesystem intact
    client.describe("fs0")
    assert "fs0" in client.list_filestores()

    client.destroy("fs0")
    # client.destroy does the confirmation under the hood, and the filesystem
    # should actually be destroyed
    assert "fs0" not in client.list_filestores()
