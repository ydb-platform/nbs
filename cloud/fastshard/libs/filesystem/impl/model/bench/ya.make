G_BENCHMARK()

TAG(ya:manual)

SRCS(
    persistent_hash_table_bench.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/impl/model

    cloud/storage/core/libs/common

    contrib/libs/silk/src/fibers
    contrib/restricted/google/benchmark
)

END()
