# librdmacm is unloaded at exit and its internal tables are reported as leaks,
# don't run test with these sanitizers for now
IF (SANITIZER_TYPE != "address" AND SANITIZER_TYPE != "memory")
    RECURSE_FOR_TESTS(
        qemu-kikimr-test
    )
ENDIF()
