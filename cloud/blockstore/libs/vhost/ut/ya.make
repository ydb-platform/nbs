UNITTEST_FOR(cloud/blockstore/libs/vhost)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    server_ut.cpp
)

PEERDIR(
    cloud/storage/core/libs/diagnostics/testlib
)

END()
