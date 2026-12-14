UNITTEST_FOR(contrib/ydb/core/mind/hive)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    contrib/ydb/library/actors/helpers
    contrib/ydb/core/base
    contrib/ydb/core/mind
    contrib/ydb/core/mind/hive
    contrib/ydb/core/testlib/default
    yql/essentials/sql/v1_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    event_history_ut.cpp
    object_distribution_ut.cpp
    scale_recommender_policy_ut.cpp
    sequencer_ut.cpp
    storage_pool_info_ut.cpp
    tenants_ut.cpp
    hive_ut.cpp
    hive_impl_ut.cpp
)

END()
