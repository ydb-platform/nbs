LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    cloud/blockstore/libs/encryption/key
    cloud/blockstore/libs/root_kms/iface

    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/grpc

    library/cpp/threading/future

    contrib/ydb/public/api/client/yc_private/kms
)

END()

RECURSE_FOR_TESTS(
    ut
)
