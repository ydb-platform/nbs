PROTO_LIBRARY()

ONLY_TAGS(GO_PROTO)

PEERDIR(
    cloud/disk_manager/internal/pkg/types
)

SRCS(
    attach_quota_task.proto
    create_filesystem_from_snapshot_task.proto
    create_filesystem_task.proto
    create_quota_task.proto
    delete_filesystem_task.proto
    delete_quota_task.proto
    filesystem.proto
    resize_filesystem.proto
)

END()
