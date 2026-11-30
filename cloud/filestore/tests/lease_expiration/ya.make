PY3TEST()

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/large.inc)
ELSE()
    INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/medium.inc)
ENDIF()

TEST_SRCS(test.py)

PEERDIR(
    cloud/filestore/config
    cloud/filestore/tests/python/lib

    cloud/storage/core/tools/testing/qemu/lib

    contrib/ydb/core/protos
    cloud/storage/core/tests/ydb

    contrib/ydb/tests/library
    contrib/python/requests/py3

    library/python/fs
    library/python/retry
    library/python/testing/yatest_common
)

DEPENDS(
    cloud/filestore/apps/client
    cloud/filestore/apps/server
    cloud/filestore/apps/vhost

    cloud/storage/core/tools/testing/qemu/bin
    cloud/storage/core/tools/testing/qemu/image-noble

    # Not the prebuilt ydbd: the test relies on the reduced NodeBroker
    # MIN_LEASE_DURATION from import-ydb/patches/pr-5372.patch
    contrib/ydb/apps/ydbd
)

DATA(arcadia/cloud/storage/core/tools/testing/qemu/keys)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tools/testing/qemu/bin/qemu-params.inc)

END()
