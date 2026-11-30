GO_LIBRARY()

SRCS(
    backup_bucket.go
)

GO_TEST_SRCS(
    backup_bucket_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
