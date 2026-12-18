import pytest
import socket

import cloud.storage.core.tools.testing.fio.lib as fio

from cloud.filestore.tests.python.lib.common import get_filestore_mount_path

SCENARIOS = ["randrw"]

BLOCK_SIZE = 4096

SIZES = [1 * fio.MB]

ALIGNED_TESTS = fio.generate_tests(
    offset=0,
    sizes=SIZES,
    iodepths=[1],
    numjobs=[4],
    scenarios=SCENARIOS)


@pytest.mark.parametrize("name", ALIGNED_TESTS.keys())
def test_fio_aligned(name):
    for index, iface in socket.if_nameindex():
        print("network interface name: ", iface)


    mount_dir = get_filestore_mount_path()
    file_name = fio.get_file_name(mount_dir, name)

    fio.run_test(file_name, ALIGNED_TESTS[name], fail_on_errors=True)

    assert False
