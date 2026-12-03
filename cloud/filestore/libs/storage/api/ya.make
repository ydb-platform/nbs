LIBRARY(filestore-libs-storage-api)

SRCS(
    components.cpp
    events.cpp
    service.cpp
    ss_proxy.cpp
    tablet.cpp
    tablet_proxy.cpp
)

PEERDIR(
    cloud/filestore/config
    cloud/filestore/libs/service
    cloud/filestore/private/api/protos
    cloud/filestore/public/api/protos
    cloud/storage/core/libs/common
    cloud/storage/core/libs/kikimr
    cloud/storage/core/libs/rdma/iface
    contrib/ydb/library/actors/core
    contrib/ydb/core/base
    contrib/ydb/core/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
