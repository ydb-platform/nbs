LIBRARY()

#INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

GENERATE_ENUM_SERIALIZATION(alloc.h)
GENERATE_ENUM_SERIALIZATION(range_locks.h)

SRCS(
    alloc.cpp
    binary_reader.cpp
    binary_writer.cpp
    blob.cpp
    blob_builder.cpp
    block.cpp
    block_list.cpp
    block_list_decode.cpp
    block_list_encode.cpp
    block_list_spec.cpp
    channels.cpp
    compaction_map.cpp
    deletion_markers.cpp
    fresh_blocks.cpp
    filesystem_event_subscriptions.cpp
    fresh_bytes.cpp
    garbage_queue.cpp
    group_by.cpp
    internal_request_id.cpp
    large_blocks.cpp
    layer.cpp
    metadata_cache.cpp
    mixed_blocks.cpp
    monpage_helpers.cpp
    node_access_stats.cpp
    node_latency_stats.cpp
    node_ref.cpp
    node_session_stat.cpp
    operation.cpp
    profile_log_events.cpp
    quota.cpp
    range_locks.cpp
    read_ahead.cpp
    request_metrics.cpp
    shard_balancer.cpp
    sparse_segment.cpp
    split_range.cpp
    throttler_logger.cpp
    throttling_policy.cpp
    xattr_acl_helpers.cpp
)

PEERDIR(
    cloud/filestore/libs/diagnostics/events
    cloud/filestore/libs/storage/api
    cloud/filestore/libs/storage/model
    cloud/filestore/private/api/protos

    cloud/storage/core/libs/common
    cloud/storage/core/libs/tablet/model
    cloud/storage/core/libs/throttling
    cloud/storage/core/protos

    library/cpp/containers/intrusive_rb_tree
    library/cpp/containers/stack_vector
)

END()

RECURSE_FOR_TESTS(
    bench
    ut
)
