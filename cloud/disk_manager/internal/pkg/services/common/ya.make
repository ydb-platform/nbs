GO_LIBRARY()

SRCS(
    checkpoints_for_images_and_snapshots.go
)

GO_TEST_SRCS(
    checkpoints_for_images_and_snapshots_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
