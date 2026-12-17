GO_LIBRARY()

SRCS(
    restore_snapshot_metadata_task.go
    backup_snapshot_task.go
    clear_deleted_snapshots_task.go
    collect_backup_queue_metrics_task.go
    create_snapshot_from_disk_task.go
    delete_backup_meta_task.go
    delete_snapshot_task.go
    interface.go
    export.go
    export_snapshot_task.go
    register.go
    schedule_backup_snapshot_tasks.go
    service.go
)

GO_TEST_SRCS(
    restore_snapshot_metadata_task_test.go
    collect_backup_queue_metrics_task_test.go
    export_snapshot_task_test.go
    create_snapshot_from_disk_disabled_zones_test.go
    delete_backup_meta_task_test.go
    schedule_backup_snapshot_tasks_test.go
    service_test.go
)

END()

RECURSE(
    config
    protos
)

RECURSE_FOR_TESTS(
    mocks
    tasks_tests
    tests
)
