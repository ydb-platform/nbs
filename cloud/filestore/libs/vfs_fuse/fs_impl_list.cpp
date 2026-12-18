#include "fs_impl.h"

#include "fs_directory_content_format.h"
#include "fs_directory_handle.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>

#include <util/generic/cast.h>

#include <sys/stat.h>

namespace NCloud::NFileStore::NFuse {

using namespace NCloud::NFileStore::NVFS;

////////////////////////////////////////////////////////////////////////////////

void TFileSystem::ClearDirectoryCache()
{
    DirectoryHandleCache->Clear();
}

////////////////////////////////////////////////////////////////////////////////
// directory listing

void TFileSystem::OpenDir(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("OpenDir #" << ino << " @" << fi->flags);

    const auto id = DirectoryHandleCache->CreateHandle(ino);

    fuse_file_info info = {};
    info.flags = fi->flags;
    info.fh = id;

    const int res = ReplyOpen(*callContext, {}, req, &info);
    if (res != 0) {
        // syscall was interrupted
        DirectoryHandleCache->RemoveHandle(id);
    }
}

void TFileSystem::ReadDir(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    size_t size,
    off_t offset,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("ReadDir #" << ino
        << " offset:" << offset
        << " size:" << size
        << " fh:" << fi->fh);

    auto handle =
        ValidateAndGetDirectoryHandle(*callContext, req, ino, fi->fh);
    if (!handle) {
        return;
    }

    auto reply = [=] (TFileSystem& fs, const TDirectoryContent& content) {
        TBuffer c(content.GetData(), content.GetSize());

        auto error = ResetCacheTimeouts(
            c.Data(),
            c.Size(),
            [&] (ui64 nodeId) {
                return content.CacheVersion == 0 || // loaded from persistent storage
                       !fs.NodeAttrsCache.IsCacheable(
                           nodeId,
                           content.CacheVersion);
            },
            [&] (TStringBuf name) {
                return content.CacheVersion == 0 || // loaded from persistent storage
                       fs.DirectoryEntryVersionCache->GetVersion(ino, name) >
                       content.CacheVersion;
            });

        if (HasError(error)) {
            STORAGE_ERROR("request #" << fuse_req_unique(req)
                << " ResetCacheTimeouts error: "
                << FormatError(error).Quote());
        }

        //
        // Returning success to the guest but tracking the error (if any) in our
        // metrics.
        //

        fs.ReplyBuf(*callContext, error, req, c.Data(), c.Size());
    };

    if (!offset) {
        // Directory contents need to be refreshed on rewinddir(). Skip the
        // cache call when the handle has nothing to drop (e.g. the first
        // ReadDir after OpenDir).
        if (!handle->IsEmpty()) {
            DirectoryHandleCache->ResetHandle(fi->fh);
        }
    } else {
        auto result = handle->ReadContent(size, offset);
        if (!CheckError(*callContext, req, result.GetError())) {
            return;
        }
        const auto& readResult = result.GetResult();
        if (readResult.Status != TReadContentResult::EStatus::Miss) {
            reply(*this, readResult.DirectoryContent);
            return;
        }
    }

    auto request = StartRequest<NProto::TListNodesRequest>(ino);
    request->SetCookie(handle->GetCookie());
    request->SetMaxBytes(Config->GetMaxMetadataBufferSize());

    // We don't know the nodes yet so we have to adjust the node size after
    // receiving ListNodes response.
    //
    // During ListNodes call, a node may be flushed and the information
    // about the node may be removed from WriteBackCache, and ListNodes
    // may return size without considering cached WriteData requests.
    //
    // Acquiring a node state reference prevents metadata from removal
    // for flushed nodes.
    const ui64 nodeStateRefId =
        WriteBackCache ? WriteBackCache.AcquireNodeStateRef() : 0;

    const ui64 version = GlobalCacheVersion.load(std::memory_order_acquire);

    Session->ListNodes(callContext, std::move(request))
        .Subscribe(
            [=, fh = fi->fh, ptr = weak_from_this()](auto future) -> void
            {
                auto self = ptr.lock();

                Y_DEFER
                {
                    if (self && nodeStateRefId) {
                        self->WriteBackCache.ReleaseNodeStateRef(
                            nodeStateRefId);
                    }
                };

                NProto::TListNodesResponse response =
                    UnsafeExtractValue(future);
                if (!CheckResponse(self, *callContext, req, response)) {
                    return;
                }

                if (response.NodesSize() != response.NamesSize()) {
                    STORAGE_ERROR(
                        "listnodes #" << fuse_req_unique(req)
                                      << " names/nodes count mismatch");

                    self->ReplyError(
                        *callContext,
                        response.GetError(),
                        req,
                        EIO);
                    return;
                }

                TDirectoryBuilder builder(size);
                if (offset == 0) {
                    builder.Add(
                        req,
                        ".",
                        {.attr = {.st_ino = MissingNodeId, .st_mode = S_IFDIR}},
                        offset);
                    builder.Add(
                        req,
                        "..",
                        {.attr = {.st_ino = MissingNodeId, .st_mode = S_IFDIR}},
                        offset);
                }

                if (WriteBackCache) {
                    for (auto& attr: *response.MutableNodes()) {
                        AdjustNodeSize(attr);
                    }
                }

                for (size_t i = 0; i < response.NodesSize(); ++i) {
                    const auto& attr = response.GetNodes(i);
                    const auto& name = response.GetNames(i);

                    const auto entryTimeout =
                        GetEntryCacheTimeout(attr).SecondsFloat();

                    fuse_entry_param entry = {
                        .ino = attr.GetId(),
                        .attr_timeout = Config->GetAttrTimeout().SecondsFloat(),
                        .entry_timeout = entryTimeout,
                    };

                    ConvertAttr(
                        Config->GetPreferredBlockSize(),
                        attr,
                        entry.attr);
                    if (!entry.attr.st_ino) {
                        const auto error = MakeError(
                            E_IO,
                            TStringBuilder() << "#" << fuse_req_unique(req)
                                             << " listed invalid entry: parent "
                                             << ino << ", name " << name.Quote()
                                             << ", stat "
                                             << ProtoMessagePrinter.ToString(attr));

                        STORAGE_ERROR(error.GetMessage());
                        self->ReplyError(*callContext, error, req, EIO);
                        return;
                    }

                    builder.Add(req, name, entry, offset);
                }

                auto handleChunk = handle->UpdateContent(
                    size,
                    SafeIntegerCast<size_t>(offset),
                    builder.Finish(),
                    version,
                    response.GetCookie());

                STORAGE_TRACE(
                    "# " << fuse_req_unique(req) << " offset: " << offset
                         << " limit: " << size << " actual size "
                         << handleChunk.DirectoryContent.GetSize());

                self->DirectoryHandleCache->AppendChunk(
                    fh,
                    handle,
                    handleChunk);

                self->DirectoryHandleCache->CompressOldestChunk(handle);

                reply(*self, handleChunk.DirectoryContent);
            });
}

void TFileSystem::ReleaseDir(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info* fi)
{
    STORAGE_DEBUG("ReleaseDir #" << ino);

    if (!DirectoryHandleCache->RemoveHandle(fi->fh, ino)) {
        STORAGE_ERROR(
            "request #" << fuse_req_unique(req) << " consistency violation: "
                        << __func__ << " (handle.Index != ino), fh: " << fi->fh
                        << " ino: " << ino);
    }

    // should reply w/o lock
    ReplyError(*callContext, {}, req, 0);
}

std::shared_ptr<TDirectoryHandle> TFileSystem::ValidateAndGetDirectoryHandle(
    TCallContext& callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    uint64_t fh)
{
    auto replyBadHandle = [&]()
    {
        if (DirectoryHandleCache->IsPersistent()) {
            ReportBadDirectoryHandle(
                TStringBuilder() << callContext.LogString()
                                 << " EBADF was sent to the guest, fh: " << fh
                                 << " ino: " << ino);
        }
        ReplyError(callContext, ErrorInvalidHandle(fh), req, EBADF);
    };

    auto handle = DirectoryHandleCache->FindHandle(fh);
    if (!handle) {
        replyBadHandle();
        return nullptr;
    }

    if (handle->Index != ino) {
        STORAGE_ERROR(
            callContext.LogString()
            << " consistency violation: (handle.Index != ino) : ("
            << handle->Index << " != " << ino << ")");
        replyBadHandle();
        return nullptr;
    }

    return handle;
}

}   // namespace NCloud::NFileStore::NFuse
