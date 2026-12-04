LIBRARY(filestore-libs-storage-testlib)

SRCS(
    compaction_compressor.cpp
    helpers.cpp
    service_client.cpp
    ss_proxy_client.cpp
    tablet_client.cpp
    tablet_proxy_client.cpp
    test_env.cpp
    test_executor.cpp
    test_fast_shard.cpp
    ut_helpers.cpp
)

PEERDIR(
    cloud/fastshard/public/api/protos

    cloud/filestore/libs/diagnostics
    cloud/filestore/libs/storage/api
    cloud/filestore/libs/storage/core
    cloud/filestore/libs/storage/fastshard/iface
    cloud/filestore/libs/storage/fastshard/impl/factory
    cloud/filestore/libs/storage/model
    cloud/filestore/libs/storage/service
    cloud/filestore/libs/storage/ss_proxy
    cloud/filestore/libs/storage/tablet
    cloud/filestore/libs/storage/tablet/events
    cloud/filestore/libs/storage/tablet_proxy
    cloud/filestore/libs/storage/tablet_rdma
    cloud/storage/core/libs/api
    cloud/storage/core/libs/common
    cloud/storage/core/libs/compression
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/hive_proxy
    cloud/storage/core/libs/kikimr
    cloud/storage/core/libs/tablet_proxy
    contrib/ydb/core/base
    contrib/ydb/core/client/minikql_compile
    contrib/ydb/core/filestore/core
    contrib/ydb/core/mind
    contrib/ydb/core/mind/bscontroller
    contrib/ydb/core/mind/hive
    contrib/ydb/core/security
    contrib/ydb/core/tablet_flat
    contrib/ydb/core/tablet_flat/test/libs/table
    contrib/ydb/core/testlib
    contrib/ydb/core/testlib/actors
    contrib/ydb/core/testlib/basics
    contrib/ydb/library/actors/core
    library/cpp/testing/unittest
)

YQL_LAST_ABI_VERSION()

END()
