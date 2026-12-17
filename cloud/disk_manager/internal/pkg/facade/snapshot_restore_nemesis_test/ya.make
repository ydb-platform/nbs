GO_TEST_FOR(cloud/disk_manager/internal/pkg/facade)

SET_APPEND(RECIPE_ARGS --nemesis)
SET_APPEND(RECIPE_ARGS --snapshot-backup)
# These tests make backups manually. Delay regular scheduling so background
# backups do not interfere with the manual backups.
SET_APPEND(RECIPE_ARGS --snapshot-backup-schedule-interval 1h)
SET_APPEND(RECIPE_ARGS --creation-and-deletion-allowed-only-for-disks-with-id-prefix "Test")
INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/test/recipe/recipe.inc)

GO_XTEST_SRCS(
    ../snapshot_restore_test/incremental_snapshot_restore_test.go
    ../snapshot_restore_test/recovery_test.go
    ../snapshot_restore_test/snapshot_restore_test.go
)

SIZE(LARGE)
TAG(ya:fat ya:force_sandbox ya:sandbox_coverage sb:ssd)

REQUIREMENTS(
    cpu:8
    ram:24
)

END()
