LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    block_checksum.cpp
    block_range_list.cpp
    block_range_map.cpp
    block_range.cpp
    caching_allocator.cpp
    device_path.cpp
    iovector.cpp
    latency_sli.cpp
    printable_params.cpp
    request_checksum_helpers.cpp
    safe_debug_print.cpp
    split_request_helpers.cpp
    typeinfo.cpp
    volume_labels.cpp
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/public/api/protos

    cloud/storage/core/libs/common

    library/cpp/digest/crc32c
    library/cpp/threading/future
    library/cpp/deprecated/atomic

    contrib/ydb/library/actors/prof
)

IF (PROFILE_MEMORY_ALLOCATIONS)
    CFLAGS(
        -DPROFILE_MEMORY_ALLOCATIONS
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    benchmark
    ut
)
