import subprocess

import yatest.common as common


def test_device_mapper():
    subprocess.check_call(["modprobe", "loop"], timeout=20)
    subprocess.check_call(["modprobe", "dm_mod"], timeout=20)

    test_tool = common.binary_path(
        "cloud/storage/core/libs/device_mapper/ut/bin/"
        "cloud-storage-core-libs-device_mapper-ut-bin"
    )
    common.execute(test_tool, timeout=120)
