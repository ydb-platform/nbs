LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    fiber_shard.cpp
)

PEERDIR(
    cloud/fastshard/libs/common
    cloud/fastshard/public/api/protos
    cloud/fastshard/libs/filesystem/iface

    cloud/storage/core/libs/common

    library/cpp/threading/future

    contrib/libs/silk/src/fibers
)

END()

RECURSE_FOR_TESTS(
    ut
)
