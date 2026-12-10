G_BENCHMARK(core_blobstorage_vdisk_hulldb_compstrat_benchmark)

INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/large.inc)
SIZE(LARGE)

SRCS(
    main.cpp
)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/vdisk/common
    contrib/ydb/core/blobstorage/vdisk/hulldb
    contrib/ydb/core/blobstorage/vdisk/hulldb/base
    contrib/ydb/core/blobstorage/vdisk/hulldb/compstrat
    contrib/ydb/core/blobstorage/vdisk/hulldb/test
    contrib/ydb/library/actors/testlib
)

END()
