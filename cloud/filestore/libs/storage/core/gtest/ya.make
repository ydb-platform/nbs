GTEST()

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/small.inc)

SRCS(
    ../compressed_blob_write_ut.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/core
)

END()
