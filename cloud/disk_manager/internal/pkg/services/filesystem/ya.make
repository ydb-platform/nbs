GO_LIBRARY()

SRCS(
    clear_deleted_filesystems_task.go
    clear_deleted_quotas_task.go
    create_external_filesystem_task.go
    create_filesystem_common.go
    create_filesystem_from_snapshot_task.go
    create_filesystem_task.go
    create_quota_task.go
    delete_external_filesystem_task.go
    delete_filesystem_task.go
    delete_quota_task.go
    interface.go
    quota_common.go
    register.go
    resize_filesystem_task.go
    service.go
    update_quota_task.go
)

END()

RECURSE(
    config
    protos
)

RECURSE_FOR_TESTS(
    mocks
    tests
    ut
)
