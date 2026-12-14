PROGRAM(blockstore-event-log-stats)

PEERDIR(
    cloud/blockstore/libs/diagnostics/events
    cloud/blockstore/libs/service
    cloud/blockstore/tools/analytics/libs/event-log

    library/cpp/eventlog/dumper
    library/cpp/getopt
    library/cpp/histogram/hdr
)

SRCS(
    main.cpp
)

END()

RECURSE_FOR_TESTS(
    tests
)
