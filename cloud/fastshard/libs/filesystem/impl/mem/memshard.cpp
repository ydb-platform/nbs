#include "memshard.h"

#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/fastshard/libs/filesystem/iface/fs.h>
#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/filesystem/error.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/system/spinlock.h>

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
    attrs.SetLinks(1);
    attrs.SetSize(size);
    attrs.SetUid(uid);
    attrs.SetGid(gid);

    return attrs;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

using namespace NThreading;

struct TFileNode
{
    TBuffer Data;
};

struct THandle
{
    NFileStore::NProto::TNodeAttr* Attr = nullptr;
    TFileNode* FileNode = nullptr;
};

struct TDirectoryNode
{
    THashMap<TString, ui64> Name2Id;
};

/*
 *  This implementation is supposed to be used only for debugging and testing
 *  purposes and is deliberately simplified in multiple ways. For example, there
 *  is no isolation between different sessions - all sessions see all handles.
 */

class TMemFileSystemShard: public IFileSystemShard
{
private:
    const ui32 ShardNo;
    const NCloud::NProto::NFastShard::TMemFastShardConfig Config;

    TDirectoryNode Root;
    THashMap<ui64, NFileStore::NProto::TNodeAttr> Attrs;
    THashMap<ui64, TFileNode> Files;
    THashMap<ui64, THandle> Handles;
    ui64 LastNodeId = NFileSystem::RootNodeId;
    ui64 LastHandleId = 0;

    TAdaptiveLock Lock;

public:
    TMemFileSystemShard(
        ui32 shardNo,
        const NCloud::NProto::NFastShard::TMemFastShardConfig& config)
        : ShardNo(shardNo)
        , Config(config)
    {}

public:
    TFuture<NFileStore::NProto::TGetNodeAttrBatchResponse> GetNodeAttrBatch(
        NFileStore::NProto::TGetNodeAttrBatchRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TGetNodeAttrBatchResponse response;
        if (request.GetNodeId() != NFileSystem::RootNodeId) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidParent(request.GetNodeId());
            return MakeFuture(std::move(response));
        }
        for (const auto& name: request.GetNames()) {
            ui64 nodeId;
            if (!FindNodeId(name, &nodeId)) {
                *response.MutableError() =
                    NFileSystem::ErrorInvalidTarget(request.GetNodeId(), name);
                return MakeFuture(std::move(response));
            }

            const auto* a = Attrs.FindPtr(nodeId);
            if (!a) {
                *response.MutableError() = MakeError(
                    E_INVALID_STATE,
                    TStringBuilder() << "can't find attrs for " << nodeId);
                return MakeFuture(std::move(response));
            }

            auto* item = response.AddResponses();
            *item->MutableNode() = *a;
        }

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TGetNodeAttrResponse> GetNodeAttr(
        NFileStore::NProto::TGetNodeAttrRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TGetNodeAttrResponse response;
        if (request.GetNodeId() != NFileSystem::RootNodeId &&
            !request.GetName().empty())
        {
            *response.MutableError() =
                NFileSystem::ErrorInvalidParent(request.GetNodeId());
            return MakeFuture(std::move(response));
        }

        ui64 nodeId = request.GetNodeId();
        if (request.GetName() && !FindNodeId(request.GetName(), &nodeId)) {
            *response.MutableError() = NFileSystem::ErrorInvalidTarget(
                request.GetNodeId(), request.GetName());
            return MakeFuture(std::move(response));
        }

        NFileStore::NProto::TNodeAttr* a = nullptr;
        if (!FindAttrs(nodeId, &a)) {
            NProto::TError e;
            if (!request.GetName().empty()) {
                e = MakeError(
                    E_INVALID_STATE,
                    TStringBuilder() << "can't find attrs for " << nodeId);
            } else {
                e = NFileSystem::ErrorInvalidTarget(nodeId);
            }
            *response.MutableError() = std::move(e);
            return MakeFuture(std::move(response));
        }

        *response.MutableNode() = *a;
        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TSetNodeAttrResponse> SetNodeAttr(
        NFileStore::NProto::TSetNodeAttrRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TSetNodeAttrResponse response;
        NFileStore::NProto::TNodeAttr* a = nullptr;
        if (!FindAttrs(request.GetNodeId(), &a)) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidTarget(request.GetNodeId());
            return MakeFuture(std::move(response));
        }

        const ui32 flags = request.GetFlags();
        const auto& update = request.GetUpdate();

        using TRequest = NFileStore::NProto::TSetNodeAttrRequest;

        const ui64 now = MicroSeconds();
        a->SetCTime(now);
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_SIZE)) {
            a->SetMTime(now);
        }

        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_MODE)) {
            a->SetMode(update.GetMode());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_UID)) {
            a->SetUid(update.GetUid());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_GID)) {
            a->SetGid(update.GetGid());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_ATIME)) {
            a->SetATime(update.GetATime());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_MTIME)) {
            a->SetMTime(update.GetMTime());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_CTIME)) {
            a->SetCTime(update.GetCTime());
        }
        if (HasProtoFlag(flags, TRequest::F_SET_ATTR_SIZE)) {
            a->SetSize(update.GetSize());
        }

        *response.MutableNode() = *a;
        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TAccessNodeResponse> AccessNode(
        NFileStore::NProto::TAccessNodeRequest request) override
    {
        Y_UNUSED(request);
        return MakeFuture<NFileStore::NProto::TAccessNodeResponse>();
    }

    TFuture<NFileStore::NProto::TCreateNodeResponse> CreateNode(
        NFileStore::NProto::TCreateNodeRequest request) override
    {
        auto g = Guard(Lock);

        if (!request.HasFile()) {
            return NotImplemented<NFileStore::NProto::TCreateNodeResponse>(
                request);
        }

        NFileStore::NProto::TCreateNodeResponse response;
        if (request.GetNodeId() != NFileSystem::RootNodeId) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidParent(request.GetNodeId());
            return MakeFuture(std::move(response));
        }

        auto& nodeRef = Root.Name2Id[request.GetName()];
        if (nodeRef) {
            *response.MutableError() =
                NFileSystem::ErrorAlreadyExists(request.GetName());
            return MakeFuture(std::move(response));
        }

        const auto& a = CreateNodeImpl(
            request.GetFile().GetMode(),
            request.GetUid(),
            request.GetGid());
        nodeRef = a.GetId();

        *response.MutableNode() = a;
        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TUnlinkNodeResponse> UnlinkNode(
        NFileStore::NProto::TUnlinkNodeRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TUnlinkNodeResponse response;
        if (request.GetNodeId() != NFileSystem::RootNodeId) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidParent(request.GetNodeId());
            return MakeFuture(std::move(response));
        }

        auto it = Root.Name2Id.find(request.GetName());
        if (it == Root.Name2Id.end()) {
            if (!Config.GetCreateNodeUponAccess()) {
                *response.MutableError() =
                    NFileSystem::ErrorInvalidTarget(request.GetNodeId());
            }
            return MakeFuture(std::move(response));
        }

        auto ait = Attrs.find(it->second);
        Y_ABORT_UNLESS(ait != Attrs.end());
        Y_ABORT_UNLESS(ait->second.GetLinks() > 0);
        if (ait->second.GetLinks() == 1) {
            Attrs.erase(ait);
            Files.erase(it->second);
        } else {
            ait->second.SetLinks(ait->second.GetLinks() - 1);
            ait->second.SetCTime(MicroSeconds());
        }
        Root.Name2Id.erase(it);

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TCreateHandleResponse> CreateHandle(
        NFileStore::NProto::TCreateHandleRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TCreateHandleResponse response;
        if (request.GetNodeId() != NFileSystem::RootNodeId &&
            !request.GetName().empty())
        {
            *response.MutableError() =
                NFileSystem::ErrorInvalidParent(request.GetNodeId());
            return MakeFuture(std::move(response));
        }

        const ui32 flags = request.GetFlags();
        const auto createFlag =
            NFileStore::NProto::TCreateHandleRequest::E_CREATE;
        const auto exclFlag =
            NFileStore::NProto::TCreateHandleRequest::E_EXCLUSIVE;

        NFileStore::NProto::TNodeAttr* a = nullptr;
        if (request.GetName().empty()) {
            if (!FindAttrs(request.GetNodeId(), &a)) {
                *response.MutableError() =
                    NFileSystem::ErrorInvalidTarget(request.GetNodeId());
                return MakeFuture(std::move(response));
            }
        } else {
            auto it = Root.Name2Id.find(request.GetName());
            if (it == Root.Name2Id.end()) {
                if (HasProtoFlag(flags, createFlag)) {
                    a = &CreateNodeImpl(
                        request.GetMode(),
                        request.GetUid(),
                        request.GetGid());
                    const bool inserted =
                        Root.Name2Id.insert({request.GetName(), a->GetId()})
                            .second;
                    Y_ABORT_UNLESS(inserted);
                } else if (Config.GetCreateNodeUponAccess()) {
                    a = &CreateDefaultNode(request.GetName());
                } else {
                    *response.MutableError() = NFileSystem::ErrorInvalidTarget(
                        request.GetNodeId(),
                        request.GetName());
                    return MakeFuture(std::move(response));
                }
            } else {
                if (HasProtoFlag(flags, createFlag) &&
                    HasProtoFlag(flags, exclFlag))
                {
                    *response.MutableError() =
                        NFileSystem::ErrorAlreadyExists(request.GetName());
                    return MakeFuture(std::move(response));
                }

                a = &Attrs[it->second];
            }
        }

        a->SetLinks(a->GetLinks() + 1);
        const ui64 handleId = NFileSystem::ShardedId(++LastHandleId, ShardNo);
        auto& h = Handles[handleId];
        h.Attr = a;
        h.FileNode = &Files[a->GetId()];

        response.SetHandle(handleId);
        *response.MutableNodeAttr() = *a;
        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TDestroyHandleResponse> DestroyHandle(
        NFileStore::NProto::TDestroyHandleRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TDestroyHandleResponse response;
        auto it = Handles.find(request.GetHandle());
        if (it == Handles.end()) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidHandle(request.GetHandle());
            return MakeFuture(std::move(response));
        }

        auto& h = it->second;
        Y_ABORT_UNLESS(h.Attr->GetLinks() > 0);
        if (h.Attr->GetLinks() == 1) {
            Files.erase(h.Attr->GetId());
            Attrs.erase(h.Attr->GetId());
        } else {
            h.Attr->SetLinks(h.Attr->GetLinks() - 1);
        }
        Handles.erase(it);

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TAllocateDataResponse> AllocateData(
        NFileStore::NProto::TAllocateDataRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TAllocateDataResponse response;

        auto hit = Handles.find(request.GetHandle());
        if (hit == Handles.end()) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidHandle(request.GetHandle());
            return MakeFuture(std::move(response));
        }

        auto& a = *hit->second.Attr;
        auto& f = *hit->second.FileNode;

        const ui32 flags = request.GetFlags();
        const ui64 size = request.GetOffset() + request.GetLength();
        const ui64 minBorder = Min(size, a.GetSize());

        using TRequest = NFileStore::NProto::TAllocateDataRequest;

        const bool needExtend =
            a.GetSize() < size &&
            !HasProtoFlag(flags, TRequest::F_KEEP_SIZE);

        const bool shouldZero =
            (HasProtoFlag(flags, TRequest::F_PUNCH_HOLE) ||
             HasProtoFlag(flags, TRequest::F_ZERO_RANGE)) &&
            minBorder > request.GetOffset();

        const ui64 dataSize = f.Data.size();
        if (dataSize < size && needExtend) {
            f.Data.Resize(size);
        } else if (dataSize < minBorder && shouldZero) {
            f.Data.Resize(minBorder);
        }

        if (dataSize < f.Data.size()) {
            memset(f.Data.data() + dataSize, 0, f.Data.size() - dataSize);
        }

        if (shouldZero) {
            memset(
                f.Data.data() + request.GetOffset(),
                0,
                minBorder - request.GetOffset());
        }

        if (needExtend) {
            a.SetSize(size);
        }

        if (shouldZero || needExtend) {
            const ui64 now = MicroSeconds();
            a.SetMTime(now);
            a.SetCTime(now);
        }

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TAcquireLockResponse> AcquireLock(
        NFileStore::NProto::TAcquireLockRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TAcquireLockResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TReleaseLockResponse> ReleaseLock(
        NFileStore::NProto::TReleaseLockRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TReleaseLockResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TTestLockResponse> TestLock(
        NFileStore::NProto::TTestLockRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TTestLockResponse>(request);
    }

    TFuture<NFileStore::NProto::TWriteDataResponse> WriteData(
        NFileStore::NProto::TWriteDataRequest request) override
    {
        auto g = Guard(Lock);

        NFileStore::NProto::TWriteDataResponse response;

        auto hit = Handles.find(request.GetHandle());
        if (hit == Handles.end()) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidHandle(request.GetHandle());
            return MakeFuture(std::move(response));
        }

        auto& a = *hit->second.Attr;
        auto& f = *hit->second.FileNode;

        const ui64 end = request.GetOffset() + request.GetBuffer().size() -
                         request.GetBufferOffset();
        if (f.Data.size() < end) {
            const ui64 prevEnd = f.Data.size();
            f.Data.Resize(end);
            if (request.GetOffset() > prevEnd) {
                memset(
                    f.Data.data() + prevEnd,
                    0,
                    request.GetOffset() - prevEnd);
            }
        }

        //
        // Set mtime and ctime on each write, as POSIX requires
        //

        const ui64 now = MicroSeconds();
        a.SetMTime(now);
        a.SetCTime(now);
        if (a.GetSize() < end) {
            a.SetSize(end);
        }

        memcpy(
            f.Data.data() + request.GetOffset(),
            request.GetBuffer().data() + request.GetBufferOffset(),
            request.GetBuffer().size() - request.GetBufferOffset());

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TReadDataResponse> ReadData(
        NFileStore::NProto::TReadDataRequest request) override
    {
        auto g = Guard(Lock);

        if (request.IovecsSize()) {
            return NotImplemented<NFileStore::NProto::TReadDataResponse>(
                request);
        }

        NFileStore::NProto::TReadDataResponse response;

        auto hit = Handles.find(request.GetHandle());
        if (hit == Handles.end()) {
            *response.MutableError() =
                NFileSystem::ErrorInvalidHandle(request.GetHandle());
            return MakeFuture(std::move(response));
        }

        auto& f = *hit->second.FileNode;

        auto& buf = *response.MutableBuffer();
        buf.resize(request.GetLength(), 0);

        if (request.GetOffset() < f.Data.size()) {
            memcpy(
                buf.begin(),
                f.Data.data() + request.GetOffset(),
                Min(request.GetLength(), f.Data.size() - request.GetOffset()));
        }

        return MakeFuture(std::move(response));
    }

    TFuture<NFileStore::NProto::TRemoveNodeXAttrResponse> RemoveNodeXAttr(
        NFileStore::NProto::TRemoveNodeXAttrRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TRemoveNodeXAttrResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TGetNodeXAttrResponse> GetNodeXAttr(
        NFileStore::NProto::TGetNodeXAttrRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TGetNodeXAttrResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TSetNodeXAttrResponse> SetNodeXAttr(
        NFileStore::NProto::TSetNodeXAttrRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TSetNodeXAttrResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TListNodeXAttrResponse> ListNodeXAttr(
        NFileStore::NProto::TListNodeXAttrRequest request) override
    {
        return NotImplemented<NFileStore::NProto::TListNodeXAttrResponse>(
            request);
    }

    TFuture<NFileStore::NProto::TCreateSessionInternalResponse>
    CreateSessionInternal(
        NFileStore::NProto::TCreateSessionInternalRequest request) override
    {
        Y_UNUSED(request);
        return MakeFuture(NFileStore::NProto::TCreateSessionInternalResponse{});
    }

    TFuture<NFileStore::NProto::TResetSessionResponse> ResetSession(
        NFileStore::NProto::TResetSessionRequest request) override
    {
        Y_UNUSED(request);
        return MakeFuture(NFileStore::NProto::TResetSessionResponse{});
    }

    TFuture<NFileStore::NProto::TDestroySessionInternalResponse>
    DestroySessionInternal(
        NFileStore::NProto::TDestroySessionInternalRequest request) override
    {
        Y_UNUSED(request);
        return MakeFuture(
            NFileStore::NProto::TDestroySessionInternalResponse{});
    }

    [[nodiscard]] TFuture<NCloud::NProto::TError> Init() override
    {
        return MakeFuture(NCloud::NProto::TError{});
    }

    [[nodiscard]] TFuture<NCloud::NProto::TError> Format() override
    {
        auto g = Guard(Lock);

        Root = {};
        Attrs.clear();
        Files.clear();
        Handles.clear();
        LastNodeId = NFileSystem::RootNodeId;
        LastHandleId = 0;

        return MakeFuture(NCloud::NProto::TError{});
    }

    TFuture<NCloud::NProto::TError> TearDown() override
    {
        return MakeFuture(MakeError(S_OK));
    }

    [[nodiscard]] TFuture<NCloud::NProto::TError> CollectStats(
        TFileSystemShardStats* stats) const override
    {
        auto g = Guard(Lock);

        *stats = {};

        stats->UsedNodeCount = Attrs.size();
        stats->UsedNameCount = Root.Name2Id.size();
        stats->UsedHandleCount = Handles.size();

        const ui64 pageSize = 4_KB;
        for (const auto& [_, node]: Files) {
            stats->UsedPageCount +=
                AlignUp(node.Data.size(), pageSize) / pageSize;
        }

        return MakeFuture(MakeError(S_OK));
    }

    [[nodiscard]] TFuture<NCloud::NProto::TError> CollectBasicStats(
        TFileSystemShardStats* stats) const override
    {
        //
        // Everything is in memory - the regular stats are cheap enough.
        //

        return CollectStats(stats);
    }

private:
    template <typename TResponse, typename TRequest>
    TFuture<TResponse> NotImplemented(const TRequest& request)
    {
        Y_UNUSED(request);

        TResponse response;
        *response.MutableError() = MakeError(E_NOT_IMPLEMENTED);
        return MakeFuture(std::move(response));
    }

    NFileStore::NProto::TNodeAttr& CreateNodeImpl(ui32 mode, ui64 uid, ui64 gid)
    {
        const ui64 nodeId = NFileSystem::ShardedId(++LastNodeId, ShardNo);
        auto& a = Attrs[nodeId];
        a = CreateAttrs(nodeId, mode, 0 /* size */, uid, gid);
        Files[nodeId];
        return a;
    }

    NFileStore::NProto::TNodeAttr& CreateDefaultNode(const TString& name)
    {
        constexpr ui32 DefaultMode = 0664;
        constexpr ui64 DefaultUid = 1000;
        constexpr ui64 DefaultGid = 1000;
        auto& a = CreateNodeImpl(DefaultMode, DefaultUid, DefaultGid);
        if (name) {
            const bool inserted = Root.Name2Id.insert({name, a.GetId()}).second;
            Y_ABORT_UNLESS(inserted);
        }
        return a;
    }

    bool FindAttrs(ui64 nodeId, NFileStore::NProto::TNodeAttr** a)
    {
        *a = Attrs.FindPtr(nodeId);
        if (*a) {
            return true;
        }

        if (Config.GetCreateNodeUponAccess()) {
            *a = &CreateDefaultNode({} /* name */);
            return true;
        }

        return false;
    }

    bool FindNodeId(const TString& name, ui64* nodeId)
    {
        auto* p = Root.Name2Id.FindPtr(name);
        if (p) {
            *nodeId = *p;
            return true;
        }

        if (Config.GetCreateNodeUponAccess()) {
            *nodeId = CreateDefaultNode(name).GetId();
            return true;
        }

        return false;
    }

public:
    //
    // Monitoring. The mem shard has no persistent layout, so the dumps
    // are empty.
    //

    void DumpLayoutHtml(IOutputStream& out) const override
    {
        Y_UNUSED(out);
    }

    void DumpLayoutJson(IOutputStream& out) const override
    {
        out << "{}";
    }

    [[nodiscard]] NCloud::NProto::TError ValidateConfigUpdate(
        const NCloud::NProto::NFastShard::TFastShardConfig& oldConfig,
        const NCloud::NProto::NFastShard::TFastShardConfig& newConfig)
        const override
    {
        Y_UNUSED(oldConfig);
        Y_UNUSED(newConfig);

        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

IFileSystemShardPtr CreateMemFileSystemShard(
    ui32 shardNo,
    const NCloud::NProto::NFastShard::TMemFastShardConfig& config)
{
    return std::make_shared<TMemFileSystemShard>(shardNo, config);
}

}   // namespace NCloud::NFastShard
