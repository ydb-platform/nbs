GTEST()

SRCS(
    ../dup_cache_table_ut.cpp
    ../format_page_ut.cpp
    ../hash_table_page_index_ut.cpp
    ../lock_table_ut.cpp
    ../page_store_ut.cpp
    ../persistent_bitmap_ut.cpp
    ../persistent_hash_table_ut.cpp
    ../session_table_ut.cpp
    ../superblock_ut.cpp
)

PEERDIR(
    cloud/fastshard/libs/filesystem/impl/model

    cloud/storage/core/libs/common
    cloud/storage/core/protos

    contrib/restricted/googletest/googletest
)

END()
