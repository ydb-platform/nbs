PY3TEST()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/medium.inc)

TEST_SRCS(test.py)

PEERDIR(
    cloud/blockstore/tests/python/lib

    contrib/python/requests/py3
)

DEPENDS(
    cloud/blockstore/apps/server
    contrib/ydb/apps/ydbd
)

END()
