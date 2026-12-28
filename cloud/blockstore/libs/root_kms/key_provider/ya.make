LIBRARY()

SRCS(
    key_provider.cpp
)

PEERDIR(
    cloud/blockstore/libs/encryption
    cloud/blockstore/libs/root_kms/iface

    cloud/storage/core/libs/common

    library/cpp/threading/future
)

END()
