GO_TEST()

GO_TEST_SRCS(
    backup_chunks_copy_test.go
    backup_sync_test.go
    postponed_deleting_test.go
    restore_test.go
    snapshot_readiness_test.go
)

SIZE(MEDIUM)

REQUIREMENTS(ram:16)

INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/tools/ydb_recipe/recipe.inc)

END()
