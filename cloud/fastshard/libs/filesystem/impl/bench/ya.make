G_BENCHMARK()

SIZE(MEDIUM)
TIMEOUT(600)

IF (SANITIZER_TYPE)
    TAG(ya:manual)
ENDIF()

SRCS(
    registration.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/impl/bench/lib
)

# The silk crash dumper sources its gdb scripts from the source tree
# (see SetUpCrashDumperScriptDir in cloud/fastshard/libs/fiber/testlib).
DATA(arcadia/contrib/libs/silk/src/gdb)

END()

RECURSE(
    lib
)

RECURSE_FOR_TESTS(
    cpus32
    cpus8
)
