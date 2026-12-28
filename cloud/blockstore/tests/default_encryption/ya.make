PY3TEST()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/medium.inc)

TEST_SRCS(test.py)

DEPENDS(
    cloud/blockstore/apps/client
    cloud/blockstore/apps/disk_agent
    cloud/blockstore/apps/server
    contrib/ydb/apps/ydbd
)

PEERDIR(
    cloud/blockstore/tests/python/lib

    contrib/python/cryptography
)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/fake-root-kms/recipe.inc)

END()
