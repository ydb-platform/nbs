PY3TEST()

INCLUDE(${ARCADIA_ROOT}/contrib/ydb/tests/ydbd_dep.inc)

TEST_SRCS(
    test_replication_rate_control.py
)

SIZE(MEDIUM)
REQUIREMENTS(ram:20 cpu:2)

PEERDIR(
    contrib/ydb/tests/library
    contrib/ydb/tests/library/clients
)

FORK_SUBTESTS()

END()
