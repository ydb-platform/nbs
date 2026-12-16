GO_LIBRARY()

SRCS(
    common.go
    disks.go
    filesystem_snapshots.go
    filesystems.go
    images.go
    placement_groups.go
    restore_disks.go
    restore_image_metadata.go
    restore_snapshot_metadata.go
    snapshots.go
    storage.go
)

GO_TEST_SRCS(
    common_test.go
    disks_test.go
    filesystem_snapshots_test.go
    filesystems_test.go
    images_test.go
    placement_groups_test.go
    restore_image_metadata_test.go
    restore_snapshot_metadata_test.go
    snapshots_test.go
)

END()

RECURSE_FOR_TESTS(
    mocks
    tests
)
