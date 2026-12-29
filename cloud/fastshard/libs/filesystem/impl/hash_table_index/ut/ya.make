GTEST()

SRCS(
    ../shard_ut.cpp
    ../shard_ut_dupcache.cpp
    ../shard_ut_error.cpp
    ../shard_ut_helpers.cpp
    ../shard_ut_layout.cpp
    ../shard_ut_locks.cpp
    ../shard_ut_race.cpp
    ../shard_ut_sessions.cpp
    ../shard_ut_stats.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/impl/factory
    cloud/fastshard/libs/filesystem/impl/hash_table_index

    cloud/fastshard/libs/fiber/testlib
    cloud/fastshard/libs/sn/impl
    cloud/fastshard/libs/sn/server
    cloud/fastshard/libs/sn/testlib

    cloud/storage/core/libs/common
    cloud/storage/core/protos

    contrib/libs/silk/src/fibers

    contrib/restricted/googletest/googletest

    library/cpp/json
)

# The silk crash dumper sources its gdb scripts from the source tree
# (see SetUpCrashDumperScriptDir in cloud/fastshard/libs/fiber/testlib).
DATA(arcadia/contrib/libs/silk/src/gdb)

END()
