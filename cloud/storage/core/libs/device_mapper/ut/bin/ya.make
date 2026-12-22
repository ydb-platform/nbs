GTEST()

SRCS(
    ../../device_mapper_linux_ut.cpp
)

PEERDIR(
    cloud/storage/core/libs/aio
    cloud/storage/core/libs/common
    cloud/storage/core/libs/device_mapper
)

END()
