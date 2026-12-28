LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    cloud/blockstore/libs/encryption/key

    cloud/storage/core/libs/common

    library/cpp/threading/future
)

END()
