LIBRARY()

INCLUDE(${ARCADIA_ROOT}/cloud/storage/deny_ydb_dependency.inc)

SRCS(
    component.cpp
    component_registry.cpp
    dup_cache.cpp
    dup_cache_table.cpp
    format_page.cpp
    handle_table.cpp
    hash_table_page_index.cpp
    helpers.cpp
    lock_table.cpp
    name_table.cpp
    node_table.cpp
    page_store.cpp
    persistent_bitmap.cpp
    persistent_hash_table.cpp
    session_table.cpp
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
    cloud/fastshard/libs/filesystem/iface

    cloud/filestore/public/api/protos

    cloud/storage/core/libs/filesystem
)

END()

RECURSE_FOR_TESTS(
    bench
    ut
)
