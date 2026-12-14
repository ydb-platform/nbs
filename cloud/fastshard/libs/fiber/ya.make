LIBRARY()

SRCS(
    event.cpp
)

PEERDIR(
    contrib/libs/silk/src/fibers
)

END()

RECURSE(
    testlib
)
