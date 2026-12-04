PY3_LIBRARY()

PEERDIR(
    cloud/filestore/config
    cloud/filestore/private/api/protos

    cloud/filestore/public/sdk/python/client
    cloud/filestore/public/sdk/python/protos
    cloud/filestore/tools/testing/loadtest/protos

    cloud/storage/core/protos
    cloud/storage/core/tests/common
    cloud/storage/core/tests/ydb
    cloud/storage/core/tools/common/python
    cloud/storage/core/tools/testing/access_service_new/lib
    cloud/storage/core/tools/testing/access_service/lib

    contrib/python/requests/py3
    contrib/python/retrying

    contrib/ydb/tests/library
)

PY_SRCS(
    client.py
    common.py
    daemon_config.py
    endpoint.py
    fastshard.py
    fs.py
    http_proxy.py
    kikimr.py
    loadtest.py
    rdma.py
    server.py
    test_helpers.py
    vhost.py
)

END()

RECURSE_FOR_TESTS(
    ut
)
