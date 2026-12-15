#include "shard_impl.h"

#include <sys/stat.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

auto CreateAttrs(ui64 id, ui32 mode, ui64 size, ui64 uid, ui64 gid)
{
    ui64 now = MicroSeconds();

    NFileStore::NProto::TNodeAttr attrs;
    attrs.SetId(id);
    attrs.SetType(NFileStore::NProto::E_REGULAR_NODE);
    attrs.SetMode(S_IFREG | mode);
    attrs.SetATime(now);
    attrs.SetMTime(now);
    attrs.SetCTime(now);
    attrs.SetSize(size);
    attrs.SetUid(uid);
    attrs.SetGid(gid);
    attrs.SetLinks(1);

    return attrs;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError THashTableIndexShardImpl::CreateNodeImpl(
    TLoggingContext& lc,
    const TString& name,
    ui32 mode,
    ui64 uid,
    ui64 gid,
    TWriteContext& writeContext,
    NFileStore::NProto::TNodeAttr* attr)
{
    ui64 nodeId = 0;
    auto error = SuperBlock.AllocateNodeId(writeContext, &nodeId);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "CreateNodeImpl::SuperBlock.AllocateNodeId error=%s",
            FormatError(error).c_str());
        return error;
    }

    nodeId = NFileSystem::ShardedId(nodeId, ShardNo);
    *attr = CreateAttrs(nodeId, mode, 0 /* size */, uid, gid);

    error = Nodes.PutNode(*attr, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateNodeImpl::Nodes.PutNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    error = Names.Put(name, attr->GetId(), writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateNodeImpl::Names.Put error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    error = SuperBlock.UpdateCounters(
        writeContext,
        {.NodeCount = 1, .NameCount = 1});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateNodeImpl::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    SILK_DEBUG(
        "[%s] CreateNodeImpl complete, ino=%lu",
        lc.Describe().c_str(),
        nodeId);
    lc.NodeId = nodeId;
    return {};
}

NProto::TError THashTableIndexShardImpl::LinkNode(
    TLoggingContext& lc,
    const TString& name,
    ui64 targetNodeId,
    TWriteContext& writeContext,
    NFileStore::NProto::TNodeAttr* attr)
{
    TNodeTableSlot slot{};
    ui64 slotNo = 0;
    auto error = Nodes.GetNodeForUpdate(
        targetNodeId,
        writeContext,
        &slot,
        &slotNo,
        attr);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] LinkNode::Nodes.GetNodeForUpdate error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    if (slot.Links == 0) {
        //
        // The node is alive only because of handles. We shouldn't allow link
        // creation in this case.
        //

        return NFileSystem::ErrorInvalidTarget(targetNodeId);
    }

    error = Names.Put(name, attr->GetId(), writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] LinkNode::Names.Put error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    slot.Links += 1;
    slot.CTime = MicroSeconds();
    attr->SetLinks(slot.Links);
    attr->SetCTime(slot.CTime);
    error = Nodes.UpdateNode(slot, slotNo, writeContext);
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] LinkNode::Nodes.UpdateNode error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    error = SuperBlock.UpdateCounters(
        writeContext,
        {.NameCount = 1});
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] LinkNode::SuperBlock.UpdateCounters error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        return error;
    }

    SILK_DEBUG(
        "[%s] LinkNode complete, ino=%lu, links=%u",
        lc.Describe().c_str(),
        targetNodeId,
        slot.Links);
    lc.NodeId = targetNodeId;
    return {};
}

NFileStore::NProto::TCreateNodeResponse
THashTableIndexShardImpl::CreateNode(
    NFileStore::NProto::TCreateNodeRequest request)
{
    NFileStore::NProto::TCreateNodeResponse response;
    if (!CheckReady(response)) {
        return response;
    }

    if (request.GetNodeId() != NFileSystem::RootNodeId) {
        *response.MutableError() =
            NFileSystem::ErrorInvalidParent(request.GetNodeId());
        return response;
    }

    if (!request.HasFile() && !request.HasLink()) {
        *response.MutableError() = MakeError(
            E_NOT_IMPLEMENTED,
            "non-file and non-link create requests not supported");
        return response;
    }

    if (request.HasLink() && request.GetLink().GetTargetNode() == 0) {
        *response.MutableError() = MakeError(
            E_NOT_IMPLEMENTED,
            "link requests without target node are not supported");
        return response;
    }

    auto lc = MakeLoggingContext();
    lc.Name = request.GetName();
    lc.NodeId = request.GetNodeId();

    TWriteContext writeContext;
    TWriteContextGuard wcg(writeContext, *PageStore);

    NFileStore::NProto::TNodeAttr attr;
    NProto::TError error;
    {
        std::lock_guard g(Mutex);
        wcg.Init();

        const char* helperName = nullptr;
        if (request.HasFile()) {
            error = CreateNodeImpl(
                lc,
                request.GetName(),
                request.GetFile().GetMode(),
                request.GetUid(),
                request.GetGid(),
                writeContext,
                &attr);

            helperName = "CreateNodeImpl";
        } else {
            error = LinkNode(
                lc,
                request.GetName(),
                request.GetLink().GetTargetNode(),
                writeContext,
                &attr);

            helperName = "LinkNode";
        }

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateNode::%s error=%s",
                lc.Describe().c_str(),
                helperName,
                FormatError(error).c_str());
            *response.MutableError() = std::move(error);
            wcg.Rollback();
            return response;
        }

        wcg.Link();
    }

    auto pages = CollectPages(writeContext);
    error = Storage->WriteLogRecord(
        std::move(writeContext.Headers),
        writeContext.ExtractPageGroups(),
        writeContext.GetLink());
    if (HasError(error)) {
        SILK_LOG(
            LogLevel(error),
            "[%s] CreateNode::WriteLogRecord error=%s",
            lc.Describe().c_str(),
            FormatError(error).c_str());
        *response.MutableError() = std::move(error);
        PageStore->RollbackPages(writeContext.Lsn, pages);
        return response;
    }

    SILK_DEBUG("[%s] CreateNode complete", lc.Describe().c_str());

    PageStore->CommitPages(writeContext.Lsn, pages);
    *response.MutableNode() = std::move(attr);
    return response;
}

}   // namespace NCloud::NFastShard
