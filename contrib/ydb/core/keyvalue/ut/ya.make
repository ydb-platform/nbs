UNITTEST_FOR(contrib/ydb/core/keyvalue)

FORK_SUBTESTS()

SPLIT_FACTOR(30)
IF (WITH_VALGRIND OR SANITIZER_TYPE  == "thread")
    SIZE(LARGE)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    contrib/ydb/core/testlib/default
    contrib/ydb/core/util/actorsys_test
)

YQL_LAST_ABI_VERSION()

SRCS(
    keyvalue_ut.cpp
    keyvalue_collector_ut.cpp
    keyvalue_storage_read_request_ut.cpp
)

END()
