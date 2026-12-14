LIBRARY()

IF (OPENSOURCE AND NOT FORCE_FASTSHARD_IPC_STUB)
    SRCS(
        crash_dumper.cpp
        fiber_test.cpp
        silk_env.cpp
    )

    PEERDIR(
        contrib/libs/silk/src/fibers
        contrib/restricted/googletest/googletest

        library/cpp/testing/common
    )
ELSE()
    SRCS(
        crash_dumper_stub.cpp
        silk_env_stub.cpp
    )
ENDIF()

END()
