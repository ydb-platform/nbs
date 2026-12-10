UNITTEST_FOR(contrib/ydb/core/blobstorage/vdisk/hulldb/compstrat)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    contrib/ydb/core/base
    contrib/ydb/core/blobstorage/vdisk/common
    contrib/ydb/core/blobstorage/vdisk/hulldb
    contrib/ydb/core/blobstorage/vdisk/hulldb/test
    contrib/ydb/library/actors/testlib
)

SRCS(
    hulldb_compstrat_ratio_test_iterators.h
    hulldb_compstrat_ratio_ut.cpp
    hulldb_compstrat_test_context.h
    hulldb_compstrat_ut.cpp
)

END()
