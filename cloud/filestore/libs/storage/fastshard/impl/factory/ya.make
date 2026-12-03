LIBRARY()

SRCS(
    group_factory.cpp
    shard_factory.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/fastshard/iface
    cloud/filestore/libs/storage/fastshard/impl/hash_table_index
    cloud/filestore/libs/storage/fastshard/impl/mem

    cloud/fastshard/libs/sn/client
    cloud/fastshard/libs/storage_group
    cloud/fastshard/public/api/protos
)

END()
