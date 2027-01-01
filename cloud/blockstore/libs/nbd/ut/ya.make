UNITTEST_FOR(cloud/blockstore/libs/nbd)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    client_handler_ut.cpp
    mapped_device_ut.cpp
    server_handler_ut.cpp
    server_ut.cpp
    utils_ut.cpp
)

PEERDIR(
    cloud/storage/core/libs/diagnostics/testlib
)

END()
