GO_LIBRARY()

SRCS(
    checkpoints_for_images_and_snapshots.go
    export_hold.go
    export_hold_errors.go
    export_request.go
)

GO_TEST_SRCS(
    export_hold_test.go
    export_request_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
