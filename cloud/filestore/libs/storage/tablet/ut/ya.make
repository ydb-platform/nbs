UNITTEST_FOR(cloud/filestore/libs/storage/tablet)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/medium.inc)

FORK_SUBTESTS(MODULO)

SRCS(
    helpers_ut.cpp
    quota_ut.cpp
    rebase_logic_ut.cpp
    subsessions_ut.cpp
    tablet_database_ut.cpp
    tablet_state_iface_ut.cpp
    tablet_ut.cpp
    tablet_ut_adapter.cpp
    tablet_ut_cache.cpp
    tablet_ut_channels.cpp
    tablet_ut_checkpoints.cpp
    tablet_ut_compression.cpp
    tablet_ut_data.cpp
    tablet_ut_data_allocate.cpp
    tablet_ut_data_truncate.cpp
    tablet_ut_data_zerorange.cpp
    tablet_ut_external_payload.cpp
    tablet_ut_filesystem_events.cpp
    tablet_ut_handles.cpp
    tablet_ut_monitoring.cpp
    tablet_ut_nodes.cpp
    tablet_ut_nodes_filteralivenodes.cpp
    tablet_ut_nodes_internal.cpp
    tablet_ut_query.cpp
    tablet_ut_quotas.cpp
    tablet_ut_range_layout.cpp
    tablet_ut_sessions.cpp
    tablet_ut_subsessions.cpp
    tablet_ut_throttling.cpp
    tablet_ut_state_cache.cpp
    tablet_ut_unconfirmed_data.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/tablet/model/test_helpers
    cloud/filestore/libs/storage/testlib
    cloud/storage/core/libs/diagnostics/testlib
    contrib/ydb/core/testlib
)

YQL_LAST_ABI_VERSION()

END()
