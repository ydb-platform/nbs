LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

GENERATE_ENUM_SERIALIZATION(error.h)

SRCS(
    affinity.cpp
    aligned_buffer.cpp
    alloc.cpp
    backoff_delay_provider.cpp
    block_buffer.cpp
    block_data_ref.cpp
    byte_range.cpp
    byte_vector.cpp
    compressed_bitmap.cpp
    compressed_bitmap_serialization.cpp
    concurrent_queue.cpp
    connection_handler.cpp
    context.cpp
    cpu_topology.cpp
    disjoint_interval_map.cpp
    error.cpp
    file_io_service.cpp
    file_io_stats.cpp
    format.cpp
    guarded_sglist.cpp
    helpers.cpp
    history.cpp
    hostname.cpp
    ip_address.cpp
    lru_cache.cpp
    media.cpp
    numeric.cpp
    page_size.cpp
    proto_helpers.cpp
    random.cpp
    ring_buffer.cpp
    scheduler.cpp
    scheduler_test.cpp
    scoped_handle.cpp
    sglist_block_range.cpp
    sglist.cpp
    sglist_iter.cpp
    sglist_test.cpp
    simple_template.cpp
    size_interval.cpp
    startable.cpp
    task_queue.cpp
    thread.cpp
    thread_park.cpp
    thread_pool.cpp
    timer.cpp
    timer_test.cpp
    write_sync_flags.cpp
    verify.cpp
    zeroes.cpp
)

PEERDIR(
    cloud/storage/core/protos

    library/cpp/deprecated/atomic
    library/cpp/digest/crc32c
    library/cpp/ipv6_address
    library/cpp/json/writer
    library/cpp/logger
    library/cpp/lwtrace
    library/cpp/protobuf/util
    library/cpp/retry
    library/cpp/threading/future

    contrib/ydb/library/actors/prof
)

END()

RECURSE(
    manual_bench
)

RECURSE_FOR_TESTS(
    bench
    gtest
    ut
)
