LIBRARY()

SRCS(
    auth_provider.cpp
    auth_scheme.cpp
    context.cpp
    endpoint.cpp
    endpoint_test.cpp
    error.cpp
    filestore.cpp
    filestore_test.cpp
    filesystem_event.cpp
    helpers.cpp
    mask.cpp
    mediakind.cpp
    request.cpp
    service_actions.cpp
    service_auth.cpp
)

PEERDIR(
    cloud/fastshard/public/api/protos

    cloud/filestore/config
    cloud/filestore/libs/storage/tablet/protos
    cloud/filestore/private/api/protos
    cloud/filestore/public/api/protos

    cloud/storage/core/libs/common
    cloud/storage/core/libs/filesystem
    cloud/storage/core/protos

    library/cpp/digest/md5
    library/cpp/protobuf/util
    library/cpp/threading/future
)

END()

RECURSE_FOR_TESTS(
    ut
)
