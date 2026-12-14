UNITTEST_FOR(cloud/storage/core/libs/filesystem)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    error_ut.cpp
    ids_ut.cpp
    range_locks_ut.cpp
)

END()
