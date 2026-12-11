UNITTEST_FOR(contrib/ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(50)

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    kqp_flowcontrol_ut.cpp
    kqp_scan_ut.cpp
    kqp_snapshot_ranges_ut.cpp
    kqp_split_ut.cpp
)

PEERDIR(
    contrib/ydb/public/lib/ydb_cli/dump/util
    yql/essentials/sql/v1
    contrib/ydb/core/kqp
    contrib/ydb/core/kqp/ut/common
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
