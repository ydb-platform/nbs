# memory sanitizer reports false positives in system RDMA libraries,
# don't run test with it for now
IF (SANITIZER_TYPE != "memory")
    RECURSE_FOR_TESTS(
        qemu-kikimr-test
    )
ENDIF()
