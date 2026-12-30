UNITTEST_FOR(cloud/filestore/libs/diagnostics)

INCLUDE(${ARCADIA_ROOT}/cloud/filestore/tests/recipes/small.inc)

SRCS(
    aggregate_ut.cpp
    availability_counters_ut.cpp
    latency_normalization_ut.cpp
    module_stats_ut.cpp
    profile_log_events_ut.cpp
    profile_log_ut.cpp
    request_stats_ut.cpp
    user_counter_ut.cpp
)

# Sanitizer builds use the system allocator, so tcmalloc specific counters stay empty
IF (NOT SANITIZER_TYPE)
    SRCS(
        tcmalloc_stats_ut.cpp
    )
ENDIF()

PEERDIR(
    cloud/filestore/libs/diagnostics/metrics
    cloud/storage/core/libs/diagnostics/testlib
    library/cpp/eventlog/dumper
)

RESOURCE(
    data/user_counters_empty.json user_counters_empty.json
    data/user_counters.json user_counters.json
)

END()
