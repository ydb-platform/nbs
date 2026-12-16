GO_LIBRARY()

SET(
    GO_VET_FLAGS
    -printf=false
)

SRCS(
    client.go
    deleter.go
    factory.go
    interface.go
    multi_zone_client.go
    session.go
    testing_client.go
    volume_link.go
)

END()

RECURSE(
    config
)

RECURSE_FOR_TESTS(
    mocks
    tests
    ut
)
