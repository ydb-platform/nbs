GO_TEST_FOR(cloud/disk_manager/internal/pkg/facade)

SET_APPEND(RECIPE_ARGS --prevent-concurrent-disk-modifications)
SET_APPEND(RECIPE_ARGS --with-cells)
SET_APPEND(RECIPE_ARGS --enable-nbs-cell-routing)
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/internal/pkg/facade/testcommon/common.inc)

GO_XTEST_SRCS(
    transfer_volume_via_link_test.go
)

END()
