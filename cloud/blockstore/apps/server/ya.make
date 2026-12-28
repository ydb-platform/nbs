PROGRAM(nbsd)

ALLOCATOR(TCMALLOC_256K)

INCLUDE(${ARCADIA_ROOT}/cloud/storage/binaries_dependency.inc)

SRCS(
    main.cpp
)

PEERDIR(
    cloud/blockstore/libs/daemon/ydb
    cloud/blockstore/libs/kms/iface
    cloud/blockstore/libs/kms/impl
    cloud/blockstore/libs/logbroker/iface
    cloud/blockstore/libs/notify/impl
    cloud/blockstore/libs/rdma
    cloud/blockstore/libs/service
    cloud/blockstore/libs/spdk/iface

    cloud/storage/core/libs/daemon
    cloud/storage/core/libs/iam/iface
    cloud/storage/core/libs/opentelemetry/impl
    cloud/storage/core/libs/rdma/impl
    cloud/storage/core/libs/root_kms/impl

    contrib/ydb/core/security
    contrib/ydb/core/tx/schemeshard
    contrib/ydb/library/keys

    library/cpp/getopt
)

IF (BUILD_TYPE != "PROFILE" AND BUILD_TYPE != "DEBUG" AND BUILD_TYPE != "RELWITHDEBINFO")
    SPLIT_DWARF()
ENDIF()

IF (SANITIZER_TYPE)
    NO_SPLIT_DWARF()
ENDIF()

YQL_LAST_ABI_VERSION()

END()
