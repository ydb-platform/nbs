LIBRARY()

SRCS(
    blob_compression.cpp
    codec.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/tablet
    cloud/storage/core/protos

    contrib/ydb/core/base
    contrib/ydb/library/actors/util

    library/cpp/blockcodecs
)

END()

RECURSE_FOR_TESTS(
    ut
)
