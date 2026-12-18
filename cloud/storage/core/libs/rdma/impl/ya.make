LIBRARY()

SRCS(
    adaptive_wait.cpp
    buffer.cpp
    client.cpp
    event.cpp
    list.cpp
    memory_window.cpp
    observability.cpp
    poll.cpp
    rcu.cpp
    server.cpp
    test_verbs.cpp
    utils.cpp
    verbs.cpp
    work_queue.cpp
)

PEERDIR(
    cloud/storage/core/libs/rdma/iface
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    library/cpp/monlib/dynamic_counters
    library/cpp/threading/future
    contrib/libs/ibdrv
    contrib/libs/protobuf
    library/cpp/deprecated/atomic
)

IF (SANITIZER_TYPE == "address")
    SUPPRESSIONS(
        lsan.supp
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    ut
)
