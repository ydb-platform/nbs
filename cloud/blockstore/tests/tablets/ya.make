PY3TEST()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/medium.inc)

TEST_SRCS(
    test.py
    blob_depot_test.py
)

DEPENDS(
    cloud/blockstore/apps/client
    cloud/blockstore/apps/server

    contrib/ydb/apps/dstool
    contrib/ydb/apps/ydbd
)

DATA(
    arcadia/cloud/blockstore/tests/certs/server.crt
    arcadia/cloud/blockstore/tests/certs/server.key
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/public/sdk/python/client
    cloud/blockstore/tests/python/lib
    contrib/ydb/core/protos
    contrib/ydb/tests/library
)

END()
