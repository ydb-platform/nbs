LIBRARY()

SRCS(
    certificate.cpp
    client.cpp
    key_provider.cpp
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/libs/common

    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/grpc

    library/cpp/monlib/dynamic_counters
)

END()
