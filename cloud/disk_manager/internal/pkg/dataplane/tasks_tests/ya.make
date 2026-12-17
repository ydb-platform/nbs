GO_TEST_FOR(cloud/disk_manager/internal/pkg/dataplane)

SET_APPEND(RECIPE_ARGS --nbs-only)

SET_APPEND(RECIPE_ARGS --encryption)

INCLUDE(${ARCADIA_ROOT}/cloud/disk_manager/test/recipe/recipe.inc)

GO_TEST_SRCS(
    ../backup_chunks_task_test.go
    ../backup_snapshot_data_task_test.go
    ../compute_snapshot_checksum_task_test.go
    ../delete_backup_chunks_task_test.go
    ../delete_backup_snapshot_data_task_test.go
    ../delete_snapshot_data_task_test.go
    ../restore_backup_chunks_to_normal_s3_integration_test.go
    ../snapshot_fallback_integration_test.go
    ../sync_backup_s3_integration_test.go
    ../transfer_from_backup_to_disk_task_nbs_test.go
)

IF (RACE)
    SIZE(LARGE)
    TAG(
        ya:fat
        ya:force_sandbox
        ya:sandbox_coverage
    )
ELSE()
    SIZE(MEDIUM)
ENDIF()

END()
