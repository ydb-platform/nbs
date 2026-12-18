GO_PROGRAM(disk-manager-remote-test)

SRCS(
    main.go
    large_filesystem.go
)

GO_TEST_SRCS(
    large_filesystem_test.go
)

END()

RECURSE(
    config
)

RECURSE_FOR_TESTS(ut)
