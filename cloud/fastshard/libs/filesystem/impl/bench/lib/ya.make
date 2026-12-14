LIBRARY()

SRCS(
    hash_table_index_bench.cpp
    null_storage_group.cpp
    shard_bench.cpp
)

PEERDIR(
    cloud/fastshard/libs/bootstrap
    cloud/fastshard/libs/fiber/testlib
    cloud/fastshard/libs/sn/testlib
    cloud/fastshard/libs/storage_group
    cloud/fastshard/public/api/protos

    cloud/fastshard/libs/filesystem/iface
    cloud/fastshard/libs/filesystem/impl/factory
    cloud/fastshard/libs/filesystem/impl/hash_table_index

    cloud/storage/core/libs/common
    cloud/storage/core/libs/filesystem

    library/cpp/threading/future

    contrib/libs/silk/src/fibers
    contrib/restricted/google/benchmark
)

END()
