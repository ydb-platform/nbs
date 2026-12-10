UNITTEST_FOR(contrib/ydb/core/blobstorage/nodewarden)

FORK_SUBTESTS()

IF (SANITIZER_TYPE == "thread" OR WITH_VALGRIND)
    SIZE(LARGE)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    contrib/ydb/core/testlib/default
    contrib/ydb/core/util/actorsys_test
)

SRCS(
    blobstorage_executor_pool_mapping_ut.cpp
    blobstorage_node_warden_ut.cpp
    bind_queue_ut.cpp
    distconf_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
