LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

IF (OPENSOURCE AND NOT FORCE_FASTSHARD_IPC_STUB)
    SRCS(
        shard.cpp
        shard_accessnode.cpp
        shard_allocatedata.cpp
        shard_cleanup.cpp
        shard_createhandle.cpp
        shard_createnode.cpp
        shard_destroyhandle.cpp
        shard_dupcache.cpp
        shard_getnodeattr.cpp
        shard_impl.cpp
        shard_init.cpp
        shard_locks.cpp
        shard_orphans.cpp
        shard_readdata.cpp
        shard_sessions.cpp
        shard_setnodeattr.cpp
        shard_unlinknode.cpp
        shard_writedata.cpp
        shard_xattr.cpp
    )

    PEERDIR(
        cloud/fastshard/libs/filesystem/impl/fiber_bridge
        cloud/fastshard/libs/filesystem/impl/hash_table_index/resources
        cloud/fastshard/libs/filesystem/impl/model

        cloud/fastshard/libs/fiber
        cloud/fastshard/libs/ipc

        cloud/storage/core/libs/common

        contrib/libs/silk/src/fibers

        library/cpp/json
        library/cpp/resource
    )
ELSE()
    SRCS(
        shard_stub.cpp
    )
ENDIF()

PEERDIR(
    cloud/fastshard/libs/filesystem/iface

    cloud/fastshard/libs/storage_group
    cloud/fastshard/public/api/protos

    cloud/storage/core/libs/filesystem
)

END()

IF (OPENSOURCE AND NOT FORCE_FASTSHARD_IPC_STUB)
    RECURSE_FOR_TESTS(
        ut
    )
ENDIF()
