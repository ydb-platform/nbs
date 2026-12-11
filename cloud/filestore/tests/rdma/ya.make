# librdmacm is unloaded at exit and its internal tables are reported as leaks
# don't run test with address sanitizer for now
IF (SANITIZER_TYPE != "address")
    RECURSE_FOR_TESTS(
        qemu-kikimr-test
    )
ENDIF()
