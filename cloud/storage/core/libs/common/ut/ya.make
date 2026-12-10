UNITTEST_FOR(cloud/storage/core/libs/common)

SRCDIR(cloud/storage/core/libs/common)

PEERDIR(
    cloud/storage/core/libs/common
    library/cpp/testing/gmock_in_unittest
)

# this test sometimes times out under tsan
# in fact, there is no need to run it under tsan - the logic is single-threaded
IF (SANITIZER_TYPE != "thread")
    SRCS(
        compressed_bitmap_ut.cpp
    )
ENDIF()

SRCS(
    aligned_buffer_ut.cpp
    backoff_delay_provider_ut.cpp
    block_buffer_ut.cpp
    block_data_ref_ut.cpp
    byte_range_ut.cpp
    compressed_bitmap_serialization_ut.cpp
    concurrent_queue_ut.cpp
    context_ut.cpp
    cpu_topology_ut.cpp
    disjoint_interval_map_ut.cpp
    error_ut.cpp
    file_io_service_ut.cpp
    file_io_stats_ut.cpp
    guarded_sglist_ut.cpp
    history_ut.cpp
    lru_cache_ut.cpp
    media_ut.cpp
    numeric_ut.cpp
    ring_buffer_ut.cpp
    scheduler_ut.cpp
    scoped_handle_ut.cpp
    sglist_iter_ut.cpp
    sglist_ut.cpp
    simple_template_ut.cpp
    thread_pool_ut.cpp
    zeroes_ut.cpp
)

END()
