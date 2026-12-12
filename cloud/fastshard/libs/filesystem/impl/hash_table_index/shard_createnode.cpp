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

    if (!request.HasFile()) {
        *response.MutableError() = MakeError(
            E_NOT_IMPLEMENTED,
            "non-file create requests not supported");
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
        error = CreateNodeImpl(
            lc,
            request.GetName(),
            request.GetFile().GetMode(),
            request.GetUid(),
            request.GetGid(),
            writeContext,
            &attr);

        if (HasError(error)) {
            SILK_LOG(
                LogLevel(error),
                "[%s] CreateNode::CreateNodeImpl error=%s",
                lc.Describe().c_str(),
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
        std::move(writeContext.PageGroups),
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
