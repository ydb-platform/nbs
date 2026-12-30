UNITTEST_FOR(cloud/blockstore/libs/service)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    blocks_info_ut.cpp
    context_ut.cpp
    device_handler_ut.cpp
    overlapping_requests_guard_service_ut.cpp
    request_ut.cpp
    service_actions_ut.cpp
    service_filtered_ut.cpp
    split_request_service_ut.cpp
    storage_ut.cpp
)

PEERDIR(
    cloud/blockstore/libs/diagnostics
    cloud/storage/core/libs/diagnostics/testlib
)

END()
