Y_BENCHMARK()

SIZE(medium)
TIMEOUT(300)

IF (SANITIZER_TYPE)
    TAG(ya:manual)
ENDIF()

SRCS(
    bad_xattr_cache.cpp
    main.cpp
)

PEERDIR(
    cloud/filestore/libs/vfs_fuse
    cloud/filestore/libs/vfs_fuse/vhost
)

END()
