GO_TEST_FOR(cloud/disk_manager/internal/pkg/facade)

SET_APPEND(RECIPE_ARGS --large-filesystem-test)
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/test/recipe/recipe.inc)

GO_XTEST_SRCS(
    filesystem_large_shards_test.go
)

TAG(ya:manual)
SIZE(LARGE)
TIMEOUT(7200)
REQUIREMENTS(
    cpu:8
    ram:64
    disk_usage:200
)

END()
