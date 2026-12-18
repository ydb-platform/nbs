DEPENDS(
    cloud/filestore/apps/vhost
    cloud/filestore/tests/recipes/vhost
)

IF (VHOST_RESTART_INTERVAL)
    DEPENDS(
        cloud/storage/core/tools/testing/unstable-process
    )
ENDIF()

SET(RECIPE_ARGS
    --service kikimr
    --restart-interval $VHOST_RESTART_INTERVAL
    --restart-flag  $VHOST_RESTART_FLAG
)

IF (OPENSOURCE)
    SET_APPEND(RECIPE_ARGS --enable-external-data-channel)
ENDIF()

IF (NFS_USE_IC_RDMA)
    SET_APPEND(RECIPE_ARGS --use-ic-rdma)
ENDIF()

IF (VHOST_RESTART_FLAG_ON_DEMAND)
    SET_APPEND(RECIPE_ARGS --restart-flag-on-demand)
ENDIF()

IF (NFS_RDMA_INTERFACE)
    SET_APPEND(RECIPE_ARGS --rdma-interface $NFS_RDMA_INTERFACE)
ENDIF()

IF (NFS_STORAGE_CONFIG_PATCH)
    SET_APPEND(RECIPE_ARGS --storage-config-patch $NFS_STORAGE_CONFIG_PATCH)
ENDIF()

IF (NFS_SERVICE_CONFIG_PATCH)
    SET_APPEND(RECIPE_ARGS --service-config-patch $NFS_SERVICE_CONFIG_PATCH)
ENDIF()

IF (NOT OPENSOURCE OR NFS_FORCE_VERBOSE)
    SET_APPEND(RECIPE_ARGS --verbose)
ENDIF()

IF (USE_VHOST_UNIX_SOCKET)
    SET_APPEND(RECIPE_ARGS --use-unix-socket)
ENDIF()

IF (NFS_TRACE_SAMPLING_RATE)
    SET_APPEND(RECIPE_ARGS --trace-sampling-rate $NFS_TRACE_SAMPLING_RATE)
ENDIF()

IF (NFS_BS_FAILURE_PROBABILITY)
    SET_APPEND(RECIPE_ARGS --bs-failure-probability $NFS_BS_FAILURE_PROBABILITY)
ENDIF()

IF (NFS_RDMA_CONFIG)
    SET_APPEND(RECIPE_ARGS --rdma-config $NFS_RDMA_CONFIG)
ENDIF()

USE_RECIPE(
    cloud/filestore/tests/recipes/vhost/vhost-recipe
    ${RECIPE_ARGS}
)
