LIBRARY()

SRCS(
    utils.cpp
)

PEERDIR(
    cloud/blockstore/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
