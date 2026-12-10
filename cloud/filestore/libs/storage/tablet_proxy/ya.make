LIBRARY()

SRCS(
    tablet_proxy.cpp
    tablet_proxy_actor.cpp
)

PEERDIR(
    cloud/filestore/libs/rdma
    cloud/filestore/libs/service
    cloud/filestore/libs/storage/api
    cloud/filestore/libs/storage/core
    cloud/storage/core/libs/rdma/iface
    contrib/ydb/core/base
    contrib/ydb/core/tablet
    library/cpp/monlib/dynamic_counters
)

END()

RECURSE_FOR_TESTS(
    ut
)
