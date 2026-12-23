LIBRARY()

SRCS(
    rdma_protocol.cpp
    rdma_target.cpp
)

PEERDIR(
    cloud/blockstore/libs/service
    cloud/blockstore/libs/storage/protos

    contrib/ydb/library/actors/prof

    library/cpp/lwtrace
)

END()

RECURSE_FOR_TESTS(ut)
