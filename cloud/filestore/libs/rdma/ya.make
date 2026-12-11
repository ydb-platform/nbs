LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    client.cpp
    endpoint.cpp
    protocol.cpp
)

PEERDIR(
    cloud/filestore/private/api/protos

    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/rdma/iface

    contrib/ydb/library/actors/core
    contrib/ydb/library/actors/util

    library/cpp/threading/future
)

END()

RECURSE(
    helper
)

RECURSE_FOR_TESTS(ut)
