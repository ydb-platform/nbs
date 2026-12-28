DEPENDS(
    cloud/storage/core/tests/recipes/fake-root-kms
    cloud/storage/core/tools/testing/fake-root-kms
)

PEERDIR(
)

DATA(
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/ca.crt
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/server.crt
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/server.key
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/client.crt
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/client-expired.crt
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/client.key
    arcadia/cloud/storage/core/tests/recipes/fake-root-kms/certs/nbs.key
)

USE_RECIPE(cloud/storage/core/tests/recipes/fake-root-kms/fake-root-kms ${RECIPE_ARGS})
