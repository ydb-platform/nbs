PROTO_LIBRARY(filestore-public-api-protos)

INCLUDE_TAGS(GO_PROTO)
EXCLUDE_TAGS(JAVA_PROTO)

SRCS(
    action.proto
    checkpoint.proto
    cluster.proto
    const.proto
    data.proto
    endpoint.proto
    filesystem_event.proto
    fs.proto
    headers.proto
    locks.proto
    node.proto
    ping.proto
    quota.proto
    server.proto
    session.proto
)

PEERDIR(
    cloud/fastshard/public/api/protos

    cloud/storage/core/protos

    library/cpp/lwtrace/protos
)

END()
