LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/encryption
    cloud/storage/core/libs/grpc
    cloud/storage/core/libs/root_kms/iface

    library/cpp/monlib/dynamic_counters
    library/cpp/threading/future

    contrib/ydb/public/api/client/yc_private/kms
)

END()

RECURSE_FOR_TESTS(
    ut
)
