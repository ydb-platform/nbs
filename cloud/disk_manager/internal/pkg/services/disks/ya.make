GO_LIBRARY()

SRCS(
    restore_disks_task.go
    register_restore.go
    alter_disk_task.go
    assign_disk_task.go
    clear_deleted_disks_task.go
    create_disk_common.go
    create_disk_from_base_disk_task.go
    create_disk_from_image_task.go
    create_disk_from_snapshot_task.go
    create_empty_disk_task.go
    create_overlay_disk_task.go
    delete_disk_task.go
    disk_operation_execution_context.go
    exclusive_disk_access.go
    exclusive_disk_access_task.go
    migrate_disk_task.go
    resize_disk_task.go
    unassign_disk_task.go

    interface.go
    register.go
    service.go
)

GO_TEST_SRCS(
    restore_disks_task_test.go
    create_disk_backup_source_test.go
    create_disk_disabled_zones_test.go
    create_disk_from_base_disk_task_test.go
    create_empty_disk_task_test.go
    create_overlay_disk_task_test.go
    delete_disk_disabled_zones_test.go
    delete_disk_task_test.go
    exclusive_disk_access_task_test.go
    migrate_disk_task_test.go
    service_test.go
)

END()

RECURSE(
    config
    protos
)

RECURSE_FOR_TESTS(
    mocks
    recovery_tests
    tests
)
