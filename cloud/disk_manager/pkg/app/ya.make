GO_LIBRARY()

SRCS(
    controlplane.go
    dataplane.go
    export.go
    run.go
)

GO_TEST_SRCS(
    controlplane_test.go
    export_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
