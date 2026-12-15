GO_LIBRARY()

SRCS(
    collect_deletion_queue_task.go
    register.go
)

GO_TEST_SRCS(
    collect_deletion_queue_task_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
