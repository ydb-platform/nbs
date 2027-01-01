UNITTEST_FOR(cloud/blockstore/libs/storage/partition_common)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    actor_base_disk_keep_alive_ut.cpp
    actor_read_blob_ut.cpp
    actor_describe_base_disk_blocks_ut.cpp
    actor_loadfreshblobs_ut.cpp
    actor_writefreshblocks_ut.cpp
    blob_compressor_ut.cpp
    blob_error_ut.cpp
    checkpoints_in_flight_ut.cpp
    drain_actor_companion_ut.cpp
    long_running_operation_companion_ut.cpp
    part_channels_state_ut.cpp
    part_fresh_blocks_state_ut.cpp
    part_thread_safe_state_ut.cpp
)

PEERDIR(
    cloud/blockstore/libs/storage/testlib
    cloud/storage/core/libs/diagnostics/testlib
)

YQL_LAST_ABI_VERSION()

END()
