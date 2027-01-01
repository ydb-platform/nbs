UNITTEST_FOR(cloud/filestore/libs/storage/service)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/medium.inc)

FORK_SUBTESTS(MODULO)

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    SPLIT_FACTOR(14)
ENDIF()

SRCS(
    helpers_ut.cpp
    protobuf_utils_ut.cpp
    service_ut.cpp
    service_ut_compression.cpp
    service_ut_control_namespace.cpp
    service_ut_fastshard.cpp
    service_ut_filesystem_events.cpp
    service_ut_helpers.cpp
    service_ut_parentless.cpp
    service_ut_sharding.cpp
    service_ut_sharding_sessions.cpp
    service_ut_quotas.cpp
    service_ut_rdma.cpp
    service_ut_writedata_unconfirmed.cpp
    service_actor_actions_ut.cpp
    service_actor_multishard_ut.cpp
    zero_block_stats_ut.cpp
    worker_actor_pool_ut.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/tablet/events
    cloud/filestore/libs/storage/tablet/model/test_helpers
    cloud/filestore/libs/storage/testlib
    cloud/filestore/private/api/protos
    cloud/storage/core/libs/diagnostics/testlib

    contrib/ydb/core/testlib
)

YQL_LAST_ABI_VERSION()

END()
