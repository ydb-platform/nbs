LIBRARY()

GENERATE_ENUM_SERIALIZATION(device_operation_tracker.h)
GENERATE_ENUM_SERIALIZATION(mount_token.h)

SRCS(
    block_digest_factory.cpp
    block_handler.cpp
    channel_permissions.cpp
    compaction_map.cpp
    compaction_options.cpp
    compaction_policy.cpp
    compaction_type.cpp
    config.cpp
    disk_counters.cpp
    disk_validation.cpp
    forward_helpers.cpp
    bs_group_operation_tracker.cpp
    device_operation_tracker.cpp
    manually_preempted_volumes.cpp
    metrics.cpp
    monitoring_utils.cpp
    mount_token.cpp
    pending_request.cpp
    partition_budget_manager.cpp
    probes.cpp
    proto_helpers.cpp
    request_buffer.cpp
    request_info.cpp
    storage_request_counters.cpp
    tablet.cpp
    tablet_counters.cpp
    tablet_proxy_config.cpp
    tablet_schema.cpp
    tenant.cpp
    ts_ring_buffer.cpp
    unimplemented.cpp
    volume_model.cpp
    write_buffer_request.cpp
    transaction_time_tracker.cpp
)

PEERDIR(
    cloud/blockstore/config
    cloud/blockstore/libs/common
    cloud/blockstore/libs/diagnostics
    cloud/blockstore/libs/kikimr
    cloud/blockstore/libs/service
    cloud/blockstore/libs/storage/api
    cloud/blockstore/libs/storage/core/resources
    cloud/blockstore/libs/storage/model
    cloud/blockstore/libs/storage/protos
    cloud/blockstore/libs/storage/volume/model
    cloud/blockstore/public/api/protos

    cloud/storage/core/config
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    cloud/storage/core/libs/features
    cloud/storage/core/libs/kikimr
    cloud/storage/core/libs/tablet_proxy

    contrib/libs/openssl

    contrib/ydb/library/actors/core
    library/cpp/cgiparam
    library/cpp/containers/intrusive_rb_tree
    library/cpp/deprecated/atomic
    library/cpp/logger
    library/cpp/lwtrace
    library/cpp/monlib/service/pages
    library/cpp/openssl/crypto
    library/cpp/protobuf/util
    library/cpp/string_utils/base64
    library/cpp/string_utils/quote
    library/cpp/threading/hot_swap

    contrib/ydb/core/base
    contrib/ydb/core/control
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/mon
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat

    yql/essentials/sql/pg_dummy
)

END()

RECURSE_FOR_TESTS(
    ut
    benchmark
)
