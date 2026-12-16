GO_LIBRARY()

SRCS(
    common.go
    disks.go
    export.go
    export_s3.go
    export_source.go
    filesystem.go
    filesystem_snapshots.go
    images.go
    images_export.go
    operations.go
    placement_group.go
    pools.go
    private.go
    recovery_backup.go
    restore_backup_chunks_to_normal_s3.go
    restore_disks.go
    restore_image_metadata.go
    restore_snapshot_metadata.go
    restore_snapshots_dataplane_data.go
    run.go
    snapshots.go
    export_task.go
    sync_backup_s3.go
    tasks.go
)

GO_TEST_SRCS(
    export_task_test.go
    images_export_test.go
    snapshots_export_s3_test.go
    snapshots_export_source_test.go
    restore_backup_chunks_to_normal_s3_test.go
    restore_disks_test.go
    restore_image_metadata_test.go
    restore_snapshot_metadata_test.go
    restore_snapshot_test.go
    restore_snapshots_dataplane_data_test.go
    sync_backup_s3_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
