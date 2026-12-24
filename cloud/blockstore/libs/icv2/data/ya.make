LIBRARY()

SRCS(
    config.cpp
    counters.cpp
    endpoint.cpp
    request_queue.cpp
    request_tracker.cpp
    target.cpp
)

PEERDIR(
    cloud/blockstore/libs/common
    cloud/blockstore/libs/service
    cloud/blockstore/libs/storage/api
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/icv2/request_channel
    library/cpp/monlib/dynamic_counters
)

END()

RECURSE_FOR_TESTS(
    ut
)
