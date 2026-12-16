PY3TEST()

SET(FILESTORE_FAST_SHARD_STORAGE_KIND quorum_mirror)
SET(FASTSHARD_DA_RESTART_INTERVAL 20)
SRCDIR(${ARCADIA_ROOT}/cloud/filestore/tests/fastshard/fs_posix_compliance/qemu-kikimr-hash-table-index-test)
INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/fastshard/fs_posix_compliance/qemu-kikimr-hash-table-index-test/ya.make.inc)

END()
