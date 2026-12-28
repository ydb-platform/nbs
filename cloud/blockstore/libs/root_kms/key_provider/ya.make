LIBRARY()

SRCS(
    key_provider.cpp
)

PEERDIR(
    cloud/blockstore/libs/encryption

    cloud/storage/core/libs/common
    cloud/storage/core/libs/root_kms/iface

    library/cpp/threading/future
)

END()
