GO_LIBRARY()

SRCS(
    errors.go
    policy.go
)

GO_TEST_SRCS(
    policy_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
