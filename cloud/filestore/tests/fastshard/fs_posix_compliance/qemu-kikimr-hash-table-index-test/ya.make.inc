INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/medium.inc)

IF (NOT SANITIZER_TYPE)
    SPLIT_FACTOR(2)
ENDIF()

PEERDIR(
    cloud/filestore/tests/python/lib
)

TEST_SRCS(
    test.py
)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tools/testing/fs_posix_compliance/fs_posix_compliance.inc)

SET(
    NFS_STORAGE_CONFIG_PATCH
    cloud/filestore/tests/fastshard/fmdtest/configs/nfs-storage-persistent-fastshard.txt
)

SET(
    NFS_SERVICE_CONFIG_PATCH
    cloud/filestore/tests/fastshard/fmdtest/configs/vhost-sidechannel.txt
)
SET(USE_FAST_SHARD_PORT yes)

SET(QEMU_VIRTIO fs)
SET(QEMU_INSTANCE_COUNT 1)
SET(FILESTORE_VHOST_ENDPOINT_COUNT 1)
SET(FILESTORE_BLOCKS_COUNT 524288)
SET(VIRTIOFS_SERVER_COUNT 1)

SET(FILESTORE_SHARD_COUNT 1)

SET(FASTSHARD_DA_DEVICE_COUNT 3)
SET(FASTSHARD_DA_DEVICE_SIZE 1073741824)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/service-kikimr.inc)
INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/blockstore-disk-agent.inc)
INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/vhost-kikimr.inc)
INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/vhost-endpoint.inc)
INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/qemu.inc)
