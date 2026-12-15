UNITTEST_FOR(cloud/blockstore/libs/diagnostics)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/core/tests/recipes/small.inc)

PEERDIR(
    cloud/blockstore/tools/analytics/libs/event-log
    cloud/blockstore/libs/common
    cloud/blockstore/libs/diagnostics/testlib
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics/testlib

    library/cpp/eventlog/dumper
    library/cpp/resource
)

SRCS(
    config_ut.cpp
    block_digest_ut.cpp
    critical_events_ut.cpp
    fault_injection_ut.cpp
    hostname_ut.cpp
    profile_log_ut.cpp
    quota_metrics_ut.cpp
    request_stats_ut.cpp
    server_stats_ut.cpp
    stats_aggregator_ut.cpp
    volume_perf_ut.cpp
    volume_stats_ut.cpp
)

END()
