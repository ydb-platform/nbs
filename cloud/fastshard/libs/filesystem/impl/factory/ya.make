LIBRARY()

SRCS(
    group_factory.cpp
    shard_factory.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/iface
    cloud/fastshard/libs/filesystem/impl/hash_table_index
    cloud/fastshard/libs/filesystem/impl/mem

    cloud/fastshard/libs/sn/client
    cloud/fastshard/libs/storage_group
    cloud/fastshard/public/api/protos
)

END()
