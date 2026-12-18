GTEST()

SRCS(
    ../fiber_shard_ut.cpp
)

PEERDIR(
    cloud/fastshard/libs/fiber/testlib
    cloud/fastshard/libs/filesystem/impl/fiber_bridge

    contrib/restricted/googletest/googletest
)

# The silk crash dumper sources its gdb scripts from the source tree
# (see SetUpCrashDumperScriptDir in cloud/fastshard/libs/fiber/testlib).
DATA(arcadia/contrib/libs/silk/src/gdb)

END()
