UNITTEST_FOR(cloud/blockstore/libs/common)

IF (WITH_VALGRIND)
    INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/medium.inc)
ELSE()
    INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)
ENDIF()

SRCS(
    block_checksum_ut.cpp
    block_range_list_ut.cpp
    block_range_map_ut.cpp
    block_range_ut.cpp
    caching_allocator_ut.cpp
    device_path_ut.cpp
    iovector_ut.cpp
    latency_sli_ut.cpp
    printable_params_ut.cpp
    safe_debug_print_ut.cpp
    split_request_helpers_ut.cpp
)

PEERDIR(
    library/cpp/uri
)

END()
