LIBRARY(filestore-libs-storage-core)

SRCS(
    blob_id.cpp
    compressed_blob_read.cpp
    compressed_blob_write.cpp
    config.cpp
    cpu_timer.cpp
    helpers.cpp
    model.cpp
    probes.cpp
    request_info.cpp
    system_counters.cpp
    tablet.cpp
    tablet_counters.cpp
    tablet_multi_transport_sender.cpp
    tablet_schema.cpp
    tablet_tx_rescheduler.cpp
)

PEERDIR(
    cloud/filestore/config
    cloud/filestore/libs/rdma
    cloud/filestore/libs/service
    cloud/filestore/private/api/protos
    cloud/filestore/public/api/protos

    cloud/storage/core/libs/common
    cloud/storage/core/libs/compression
    cloud/storage/core/libs/features
    cloud/storage/core/libs/rdma/iface

    contrib/ydb/library/actors/core
    library/cpp/deprecated/atomic
    library/cpp/lwtrace
    library/cpp/threading/light_rw_lock

    contrib/ydb/core/base
    contrib/ydb/core/engine/minikql
    contrib/ydb/core/protos
    contrib/ydb/core/tablet
    contrib/ydb/core/tablet_flat

    yql/essentials/sql/pg_dummy
)

END()

RECURSE_FOR_TESTS(
   gtest
   ut
)
