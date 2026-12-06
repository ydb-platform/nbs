LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    memshard.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/fastshard/iface

    cloud/fastshard/public/api/protos

    cloud/storage/core/libs/common
    cloud/storage/core/libs/filesystem
)

END()

RECURSE_FOR_TESTS(
    ut
)
