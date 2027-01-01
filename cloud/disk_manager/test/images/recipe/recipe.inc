SET(RECIPE_DEPS_LIST
    cloud/disk_manager/test/images/server
    cloud/disk_manager/test/images/recipe
    cloud/disk_manager/test/images/qcow2generator
)

DEPENDS(${RECIPE_DEPS_LIST})

DATA(
    arcadia/cloud/disk_manager/test/images/recipe/data
)

IF (OPENSOURCE)
    # Images from cloud/disk_manager/test/images/resources are downloaded from
    # S3 here and happen to be downloaded partially, the recipe completes them.
    DATA(
        arcadia/build/ext_mapping.conf.json
    )

    SET(IMAGES_RECIPE_ARGS --repair-sandbox-resources)
ENDIF()

USE_RECIPE(cloud/disk_manager/test/images/recipe/recipe ${RECIPE_ARGS} ${IMAGES_RECIPE_ARGS})
