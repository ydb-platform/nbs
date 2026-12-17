GO_LIBRARY()

SRCS(
    backup_chunks_copy.go
    backup_sync_common.go
    backup_sync_tables_import.go
    common.go
    factory.go
    restore.go
    storage.go
    storage_ydb.go
    storage_ydb_impl.go
    storage_ydb_metrics.go
    storage_ydb_restore.go
    storage_ydb_restore_impl.go
)

GO_TEST_SRCS(
    storage_ydb_restore_test.go
    storage_ydb_test.go
)

END()

RECURSE(
    chunks
    compressor
    metrics
    protos
    schema
)

RECURSE_FOR_TESTS(
    mocks
    restore_tests
    tests
)
