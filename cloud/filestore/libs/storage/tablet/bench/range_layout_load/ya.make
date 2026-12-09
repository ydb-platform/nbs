PROGRAM()

SRCS(
    main.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/tablet
    cloud/filestore/libs/storage/testlib

    contrib/ydb/core/base

    library/cpp/getopt
)

YQL_LAST_ABI_VERSION()

END()
