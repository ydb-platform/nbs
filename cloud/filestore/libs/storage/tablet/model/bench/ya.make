Y_BENCHMARK()

IF (SANITIZER_TYPE)
    TAG(ya:manual)
ENDIF()

SRCS(
    mixed_blocks_bench.cpp
    mixed_blocks_range_layout_bench.cpp
)

PEERDIR(
    cloud/filestore/libs/storage/tablet/model
)

END()
