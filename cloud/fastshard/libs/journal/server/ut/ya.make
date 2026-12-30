UNITTEST_FOR(cloud/fastshard/libs/journal/server)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    builder_ut.cpp
    proto_helpers_ut.cpp
    server_ut.cpp
    service_ut.cpp
)

PEERDIR(
    cloud/storage/core/libs/diagnostics/testlib
    library/cpp/testing/unittest
    library/cpp/threading/future
)

YQL_LAST_ABI_VERSION()

END()
