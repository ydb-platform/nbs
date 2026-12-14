GTEST()

SRCS(
    ../server_ut.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/client
    cloud/fastshard/libs/filesystem/impl/mem
    cloud/fastshard/libs/filesystem/server
    cloud/fastshard/libs/filesystem/server/protos

    cloud/fastshard/libs/fiber/testlib

    library/cpp/testing/common

    contrib/libs/silk/src/fibers

    contrib/restricted/googletest/googletest
)

# The silk crash dumper sources its gdb scripts from the source tree
# (see SetUpCrashDumperScriptDir in cloud/fastshard/libs/fiber/testlib).
DATA(arcadia/contrib/libs/silk/src/gdb)

END()
