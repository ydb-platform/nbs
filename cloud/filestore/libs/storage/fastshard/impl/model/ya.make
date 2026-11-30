LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    component.cpp
    format_page.cpp
    handle_table.cpp
    hash_table_page_index.cpp
    helpers.cpp
    name_table.cpp
    node_table.cpp
    page_store.cpp
    persistent_bitmap.cpp
    persistent_hash_table.cpp
    superblock.cpp
)

PEERDIR(
    cloud/fastshard/libs/ipc
    cloud/fastshard/libs/storage_group

    cloud/storage/core/libs/common

    contrib/libs/silk/src/fibers

    library/cpp/json
)

PEERDIR(
    cloud/filestore/libs/service
    cloud/filestore/libs/storage/fastshard/iface
    cloud/filestore/libs/storage/model

    cloud/filestore/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
