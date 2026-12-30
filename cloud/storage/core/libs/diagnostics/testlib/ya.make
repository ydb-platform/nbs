LIBRARY()

SRCS(
    GLOBAL critical_events_helpers.cpp
)

PEERDIR(
    cloud/storage/core/libs/common
    cloud/storage/core/libs/diagnostics
    library/cpp/testing/hook
)

END()
