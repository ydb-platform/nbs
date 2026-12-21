GO_LIBRARY()

SRCS(
    bandwidth_limiter.go
    encrypt.go
    keys.go
    load.go
    meta.go
    metadata_list.go
    metadata_sources.go
    object_reader.go
    read_meta.go
    restore_metadata.go
    s3.go
    source.go
)

GO_TEST_SRCS(
    bandwidth_limiter_test.go
    keys_test.go
    load_test.go
    meta_test.go
    metadata_list_test.go
    metadata_sources_test.go
    object_reader_test.go
    read_meta_test.go
    restore_metadata_test.go
    s3_test.go
    source_test.go
)

END()

RECURSE(
    config
)

RECURSE_FOR_TESTS(
    tests
)
