UNITTEST_FOR(cloud/filestore/libs/storage/tablet/query)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/small.inc)

SRCS(
    executor_ut.cpp
    query_ut.cpp
)

PEERDIR(
    contrib/ydb/core/tablet_flat/test/libs/table
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

END()
