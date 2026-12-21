GO_LIBRARY()

SET(
    GO_VET_FLAGS
    -printf=false
)

SRCS(
    assert.go
    channel_with_cancellation.go
    channel_with_inflight_queue.go
    cond.go
    disabled_zones.go
    disk_kind.go
    encryption.go
    errors.go
    grpc_client_tls_provider.go
    grpc_server_tls_provider.go
    inflight_queue.go
    progress_saver.go
    stable_read.go
    util.go
)

GO_TEST_SRCS(
    disabled_zones_test.go
    disk_kind_test.go
    encryption_test.go
    grpc_tls_provider_test.go
    inflight_queue_test.go
    stable_read_test.go
)

END()

RECURSE_FOR_TESTS(
    tests
)
