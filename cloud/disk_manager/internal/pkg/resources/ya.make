GO_LIBRARY()

SRCS(
    common.go
    disks.go
    filesystems.go
    filesystem_quotas.go
    filesystem_snapshots.go
    images.go
    placement_groups.go
    snapshots.go
    storage.go
)

GO_TEST_SRCS(
    common_test.go
    disks_test.go
    encryption_test.go
    filesystems_test.go
    filesystem_quotas_test.go
    filesystem_snapshots_test.go
    images_test.go
    placement_groups_test.go
    snapshots_test.go
)

END()

RECURSE_FOR_TESTS(
    mocks
    tests
)
