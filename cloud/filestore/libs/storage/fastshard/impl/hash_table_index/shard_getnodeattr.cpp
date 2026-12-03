#include "shard_impl.h"

namespace NCloud::NFileStore::NStorage::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NProtoPrivate::TGetNodeAttrBatchResponse
THashTableIndexShardImpl::GetNodeAttrBatch(
    NProtoPrivate::TGetNodeAttrBatchRequest request)
{
    NProtoPrivate::TGetNodeAttrBatchResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (request.GetNodeId() != NFileSystem::RootNodeId) {
        *response.MutableError() =
            NFileSystem::ErrorInvalidParent(request.GetNodeId());
        return response;
    }

    for (const auto& name: request.GetNames()) {
        auto lc = MakeLoggingContext();
        lc.Name = name;
        lc.NodeId = request.GetNodeId();

        NProto::TNodeAttr attr;
        auto error = GetNodeAttr(lc, request.GetNodeId(), name, &attr);
        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] GetNodeAttrBatch::GetNodeAttr error=%s",
                lc.Describe().c_str(),
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            return response;
        }

        auto* item = response.AddResponses();
        *item->MutableNode() = std::move(attr);
    }

    return response;
}

NProto::TError THashTableIndexShardImpl::GetNodeAttr(
    TLoggingContext& lc,
    ui64 nodeId,
    const TString& name,
    NProto::TNodeAttr* attr)
{
    std::lock_guard g(Mutex);

    if (name) {
        auto error = Names.GetForLookup(name, &nodeId);
        if (HasError(error)) {
            return error;
        }
    }

    lc.NodeId = nodeId;
    SILK_DEBUG("[%s] GetNodeAttr", lc.Describe().c_str());

    return Nodes.GetNodeForLookup(nodeId, attr);
}

NProto::TGetNodeAttrResponse THashTableIndexShardImpl::GetNodeAttr(
    NProto::TGetNodeAttrRequest request)
{
    NProto::TGetNodeAttrResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (request.GetNodeId() != NFileSystem::RootNodeId &&
        !request.GetName().empty())
    {
        *response.MutableError() =
            NFileSystem::ErrorInvalidParent(request.GetNodeId());
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Name = request.GetName();
    lc.NodeId = request.GetNodeId();

    NProto::TNodeAttr attr;
    auto error =
        GetNodeAttr(lc, request.GetNodeId(), request.GetName(), &attr);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] GetNodeAttr::GetNodeAttr error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
    } else {
        *response.MutableNode() = std::move(attr);
    }

    return response;
}

}   // namespace NCloud::NFileStore::NStorage::NFastShard
