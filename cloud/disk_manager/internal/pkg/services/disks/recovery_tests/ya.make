GO_TEST_FOR(cloud/disk_manager/internal/pkg/services/disks)

GO_TEST_SRCS(
    restore_disks_test.go
)

SET_APPEND(RECIPE_ARGS --nbs-only --multiple-nbs)
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/test/recipe/recipe.inc)
SIZE(MEDIUM)
REQUIREMENTS(
    ram:16
    cpu:4
)
END()
