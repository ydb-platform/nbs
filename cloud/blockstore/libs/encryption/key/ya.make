LIBRARY()

SRCS(
    encryption_key.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/endpoints/keyring

    library/cpp/string_utils/base64

    contrib/libs/openssl
)

END()
