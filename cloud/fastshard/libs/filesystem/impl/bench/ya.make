G_BENCHMARK()

IF (SANITIZER_TYPE)
    TAG(ya:manual)
ENDIF()

SRCS(
    registration.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/impl/bench/lib
)

END()

RECURSE(
    lib
)

RECURSE_FOR_TESTS(
    cpus32
    cpus8
)
