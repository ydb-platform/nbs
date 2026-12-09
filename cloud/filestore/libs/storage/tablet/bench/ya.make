Y_BENCHMARK()

SIZE(medium)
TIMEOUT(300)

IF (SANITIZER_TYPE)
    TAG(ya:manual)
ENDIF()

SRCS(
    tablet_bench.cpp
    tablet_state_iface_bench.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/testlib
)

PEERDIR(
    cloud/filestore/libs/storage/tablet
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    range_layout_load
)
