GTEST()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    ../ip_address_ut.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
)

END()
