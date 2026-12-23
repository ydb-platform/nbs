GO_TEST_FOR(cloud/disk_manager/internal/pkg/facade)

SET_APPEND(RECIPE_ARGS --with-filestore-cells)
SET_APPEND(RECIPE_ARGS --shard-management-test)
SET_APPEND(RECIPE_ARGS --filestore-control-requests-timeout 5m)
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/internal/pkg/facade/testcommon/common.inc)

GO_XTEST_SRCS(
    filesystem_shard_management_test.go
)

END()
