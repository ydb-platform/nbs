UNITTEST_FOR(cloud/filestore/libs/storage/core)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/small.inc)

SRCS(
    compressed_blob_read_ut.cpp
    config_ut.cpp
    cpu_timer_ut.cpp
    helpers_ut.cpp
    model_ut.cpp
)

END()
