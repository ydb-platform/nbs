LIBRARY()

SRCS(
    counters.cpp
    data_endpoint_factory.cpp
    data_endpoint_factory_stub.cpp
)

PEERDIR(
    cloud/blockstore/libs/service
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/icv2/peer/iface
    library/cpp/monlib/dynamic_counters
)

END()

RECURSE_FOR_TESTS(ut)
