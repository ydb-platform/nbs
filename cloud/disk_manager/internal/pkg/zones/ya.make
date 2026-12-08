GO_LIBRARY()

SRCS(
    cells.go
    collect_deletion_queue_task.go
    delete.go
    deletion_queue.go
    errors.go
    nbs.go
    nfs.go
    policy.go
    register.go
)

GO_TEST_SRCS(
    cells_test.go
    collect_deletion_queue_task_test.go
    delete_test.go
    factories_test.go
    policy_test.go
)

END()

RECURSE(
    storage
)

RECURSE_FOR_TESTS(
    mocks
    tests
)
