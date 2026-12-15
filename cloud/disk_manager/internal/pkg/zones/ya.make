GO_LIBRARY()

SRCS(
    deletion_queue.go
    errors.go
    policy.go
)

GO_TEST_SRCS(
    deletion_queue_test.go
    policy_test.go
)

END()

RECURSE(
    collector
    storage
)

RECURSE_FOR_TESTS(
    tests
)
