UNITTEST_FOR(contrib/ydb/core/grpc_services)

TAG(ya:manual)

SIZE(MEDIUM)

SRCS(
    read_rows_bench.cpp
)

PEERDIR(
    contrib/ydb/core/kqp
    contrib/ydb/core/kqp/ut/common
    contrib/ydb/core/ydb_convert
    contrib/ydb/public/sdk/cpp/src/client/proto
    yql/essentials/types/binary_json
    yql/essentials/sql/pg_dummy
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

END()
