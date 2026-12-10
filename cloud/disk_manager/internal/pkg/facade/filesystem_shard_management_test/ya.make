GO_TEST_FOR(cloud/disk_manager/internal/pkg/facade)

SET_APPEND(RECIPE_ARGS --shard-management-test)
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/test/recipe/recipe.inc)

GO_XTEST_SRCS(
    filesystem_shard_management_test.go
)

SIZE(MEDIUM)

REQUIREMENTS(
    cpu:4
    ram:16
    disk_usage:200
)

END()
