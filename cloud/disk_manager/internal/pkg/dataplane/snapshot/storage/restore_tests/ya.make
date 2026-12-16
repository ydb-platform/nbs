GO_TEST()

GO_TEST_SRCS(
    restore_test.go
)

SIZE(MEDIUM)

REQUIREMENTS(ram:16)

INCLUDE(${ARCADIA_ROOT}/contrib/ydb/public/tools/ydb_recipe/recipe.inc)

END()
