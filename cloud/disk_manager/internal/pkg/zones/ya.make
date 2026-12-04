GO_LIBRARY()

SRCS(
    cells.go
    errors.go
    nbs.go
    nfs.go
    policy.go
)

GO_TEST_SRCS(
    cells_test.go
    clients_test.go
    policy_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
