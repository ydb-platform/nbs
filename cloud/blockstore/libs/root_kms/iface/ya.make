LIBRARY()

SRCS(
    client.cpp
    key_provider.cpp
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/libs/common
    cloud/blockstore/libs/encryption/key
)

END()
