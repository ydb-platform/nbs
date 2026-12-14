PY3TEST()

ENV(YDB_CLI_BINARY="contrib/ydb/apps/ydb/ydb")
INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/ydbd_dep.inc)
ENV(MOTO_SERVER_PATH="contrib/python/moto/bin/moto_server")

TEST_SRCS(
    test_types_and_formats.py
)

PY_SRCS(
    base.py
)

SIZE(MEDIUM)

PEERDIR(
    contrib/ydb/tests/library
    contrib/ydb/tests/library/test_meta
    contrib/ydb/public/sdk/python
    contrib/ydb/public/sdk/python/enable_v3_new_behavior
    contrib/python/boto3
    library/recipes/common
    contrib/ydb/tests/olap/common
)

DEPENDS(
    contrib/ydb/apps/ydb
    contrib/python/moto/bin
)

END()
