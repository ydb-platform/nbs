#include "shard_impl.h"

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

NFileStore::NProto::TGetNodeAttrBatchResponse
THashTableIndexShardImpl::GetNodeAttrBatch(
    NFileStore::NProto::TGetNodeAttrBatchRequest request)
{
    NFileStore::NProto::TGetNodeAttrBatchResponse response;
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

        NFileStore::NProto::TNodeAttr attr;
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
    NFileStore::NProto::TNodeAttr* attr)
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

NFileStore::NProto::TGetNodeAttrResponse THashTableIndexShardImpl::GetNodeAttr(
    NFileStore::NProto::TGetNodeAttrRequest request)
{
    NFileStore::NProto::TGetNodeAttrResponse response;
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

    NFileStore::NProto::TNodeAttr attr;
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

}   // namespace NCloud::NFastShard
