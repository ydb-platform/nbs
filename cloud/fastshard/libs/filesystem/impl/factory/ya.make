LIBRARY()

SRCS(
    group_factory.cpp
)

IF (OPENSOURCE AND NOT FORCE_FASTSHARD_IPC_STUB)
    SRCS(
        shard_factory.cpp
    )

    PEERDIR(
        contrib/libs/silk/src/util
    )
ELSE()
    SRCS(
        shard_factory_stub.cpp
    )
ENDIF()

PEERDIR(
    cloud/fastshard/libs/filesystem/iface
    cloud/fastshard/libs/filesystem/impl/hash_table_index
    cloud/fastshard/libs/filesystem/impl/mem

    cloud/fastshard/libs/sn/client
    cloud/fastshard/libs/storage_group
    cloud/fastshard/public/api/protos
)

END()
