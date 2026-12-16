LIBRARY()

GENERATE_ENUM_SERIALIZATION(request.h)

SRCS(
    aligned_device_handler.cpp
    auth_provider.cpp
    auth_scheme.cpp
    blocks_info.cpp
    context.cpp
    device_handler.cpp
    overlapping_requests_guard_service.cpp
    overlapping_requests_guard.cpp
    request_helpers.cpp
    request.cpp
    service_actions.cpp
    service_auth.cpp
    service_error_transform.cpp
    service_filtered.cpp
    service_method.cpp
    service_null.cpp
    service_test.cpp
    service.cpp
    split_request_service.cpp
    storage_provider.cpp
    storage_test.cpp
    storage.cpp
    unaligned_device_handler.cpp
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/libs/common
    cloud/blockstore/private/api/protos
    cloud/blockstore/public/api/protos

    cloud/storage/core/libs/common

    library/cpp/json
    library/cpp/lwtrace
)

END()

RECURSE_FOR_TESTS(ut)
