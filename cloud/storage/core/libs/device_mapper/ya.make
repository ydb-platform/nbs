LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

IF (OS_LINUX)
    SRCS(
        device_mapper_linux.cpp
    )
ENDIF()

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    contrib/libs/linux-headers
)

END()

IF (OS_LINUX)
    RECURSE_FOR_TESTS(
        ut
    )
ENDIF()
