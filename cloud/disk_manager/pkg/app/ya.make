GO_LIBRARY()

SRCS(
    backup.go
    controlplane.go
    dataplane.go
    export.go
    run.go
)

GO_TEST_SRCS(
    export_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
