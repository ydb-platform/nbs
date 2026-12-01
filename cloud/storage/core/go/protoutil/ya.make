GO_LIBRARY()

SRCS(
    flags.go
)

GO_TEST_SRCS(
    flags_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
