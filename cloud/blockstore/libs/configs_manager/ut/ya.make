UNITTEST_FOR(cloud/blockstore/libs/configs_manager)

IF (SANITIZER_TYPE == "thread")
    FORK_SUBTESTS(MODULO)
    SPLIT_FACTOR(4)
ENDIF()

SRCS(
    configs_manager_renderer_ut.cpp
    configs_manager_test_helpers.cpp
    configs_manager_ut.cpp
)

PEERDIR(
    cloud/blockstore/libs/config
    cloud/blockstore/libs/kikimr
    cloud/blockstore/libs/storage/core
    cloud/storage/core/libs/diagnostics

    contrib/ydb/core/cms/console
    contrib/ydb/core/control
    contrib/ydb/core/protos
    contrib/ydb/core/testlib

    library/cpp/html/pcdata
    library/cpp/logger
)

END()
