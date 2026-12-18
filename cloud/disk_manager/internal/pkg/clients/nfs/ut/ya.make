GO_TEST_FOR(cloud/disk_manager/internal/pkg/clients/nfs)

GO_TEST_SRCS(
    client_timeout_test.go
    factory_test.go
    filesystem_exists_test.go
)

END()
