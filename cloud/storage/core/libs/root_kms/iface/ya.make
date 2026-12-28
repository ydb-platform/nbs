LIBRARY()

SRCS(
    client.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/encryption

    library/cpp/threading/future
)

END()
