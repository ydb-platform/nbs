#include "fs_impl.h"

#include <cloud/filestore/libs/vfs/fsync_queue.h>

#include <cloud/storage/core/libs/common/helpers.h>

#include <util/string/builder.h>

#include <sys/xattr.h>

namespace NCloud::NFileStore::NFuse {

using namespace NCloud::NFileStore::NVFS;

namespace {

constexpr TStringBuf AclAccess = "system.posix_acl_access";
constexpr TStringBuf AclDefault = "system.posix_acl_default";

bool IsPosixAcl(const TString& xattr)
{
    return xattr == AclAccess || xattr == AclDefault;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////
// node attributes

void TFileSystem::SetAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    struct stat* attr,
    int to_set,
    fuse_file_info*)
{
    STORAGE_DEBUG("SetAttr #" << ino << " mask:" << to_set);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TSetNodeAttrRequest>(ino);

    auto* update = request->MutableUpdate();
    int flags = 0;
    if (to_set & FUSE_SET_ATTR_MODE) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_MODE);
        update->SetMode(attr->st_mode);
    }
    if (to_set & FUSE_SET_ATTR_UID) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_UID);
        update->SetUid(attr->st_uid);
    }
    if (to_set & FUSE_SET_ATTR_GID) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_GID);
        update->SetGid(attr->st_gid);
    }
    if (to_set & FUSE_SET_ATTR_SIZE) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_SIZE);
        update->SetSize(attr->st_size);
    }
    if (to_set & FUSE_SET_ATTR_ATIME) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_ATIME);
        update->SetATime(ConvertTimeSpec(attr->st_atim).MicroSeconds());
    } else if (to_set & FUSE_SET_ATTR_ATIME_NOW) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_ATIME);
        update->SetATime(MicroSeconds());
    }
    if (to_set & FUSE_SET_ATTR_MTIME) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_MTIME);
        update->SetMTime(ConvertTimeSpec(attr->st_mtim).MicroSeconds());
    } else if (to_set & FUSE_SET_ATTR_MTIME_NOW) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_MTIME);
        update->SetMTime(MicroSeconds());
    }
#if defined(FUSE_VIRTIO)
    if (to_set & FUSE_SET_ATTR_CTIME) {
        flags |= ProtoFlag(NProto::TSetNodeAttrRequest::F_SET_ATTR_CTIME);
        update->SetCTime(ConvertTimeSpec(attr->st_ctim).MicroSeconds());
    }
#endif

    request->SetFlags(flags);

    const auto reqId = callContext->RequestId;
    FSyncQueue->Enqueue(reqId, TNodeId {ino});

    const ui64 version = GlobalCacheVersion.load(std::memory_order_acquire);

    //
    // A SetAttr which doesn't change the size doesn't flush WriteBackCache -
    // the size in the response doesn't include the cached data. The data
    // cached after this point invalidates the node (see GetAttr).
    //

    const ui64 maxWrittenOffset =
        WriteBackCache && !(to_set & FUSE_SET_ATTR_SIZE)
            ? WriteBackCache.GetMaxWrittenOffset(ino)
            : 0;

    auto callback = [=, ptr = weak_from_this()](const auto& future)
    {
        auto self = ptr.lock();
        if (!self) {
            return;
        }

        const auto& response = future.GetValue();
        const auto& error = response.GetError();
        self->FSyncQueue->Dequeue(reqId, error, TNodeId{ino});

        if (self->CheckNodeError(*callContext, req, error)) {
            if (to_set & FUSE_SET_ATTR_MODE) {
                // Changing the file mode can update the permissions in
                // system.posix_acl_access, so invalidate its cache entry.
                self->InvalidateCachedXAttr(ino, AclAccess.data());
            }

            const bool cacheable =
                self->InvalidateCachedNodeAttrsUponOwnChange(ino, version);

            auto attrs = response.GetNode();
            attrs.SetSize(Max(attrs.GetSize(), maxWrittenOffset));
            self->ReplyAttrWithCache(
                *callContext,
                error,
                req,
                attrs,
                cacheable);
        }
    };

    if (WriteBackCache) {
        WriteBackCache.SetNodeAttr(callContext, std::move(request))
            .Subscribe(std::move(callback));
    } else {
        Session->SetNodeAttr(callContext, std::move(request))
            .Subscribe(std::move(callback));
    }
}

void TFileSystem::GetAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    fuse_file_info*)
{
    STORAGE_DEBUG("GetAttr #" << ino);

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    const bool cacheHit = TryReplyAttrFromCache(*callContext, req, ino);
    MetadataCacheStats->CountGetAttr(cacheHit);
    if (cacheHit) {
        return;
    }

    auto request = StartRequest<NProto::TGetNodeAttrRequest>(ino);

    //
    // The version is loaded before reading the WriteBackCache state: a write
    // acknowledged after the version is loaded invalidates the node with a
    // newer version, so the response is not cached; a write acknowledged
    // before that is either still cached in WriteBackCache (then
    // maxWrittenOffset is nonzero and the response is not cached) or already
    // flushed before the request is sent.
    //

    const ui64 version = GlobalCacheVersion.load(std::memory_order_acquire);

    // Take into account cached WriteData requests
    const ui64 maxWrittenOffset =
        WriteBackCache ? WriteBackCache.GetMaxWrittenOffset(ino) : 0;

    Session->GetNodeAttr(callContext, std::move(request))
        .Subscribe(
            [=, ptr = weak_from_this()](auto future)
            {
                NProto::TGetNodeAttrResponse response =
                    UnsafeExtractValue(future);
                auto self = ptr.lock();
                if (self && self->CheckNodeError(
                        *callContext, req, response.GetError()))
                {
                    //
                    // The attrs of a node with the data cached in
                    // WriteBackCache are going to change upon flush, which
                    // doesn't produce an invalidation if it changes only
                    // the timestamps.
                    //

                    if (!maxWrittenOffset) {
                        self->UpdateCachedNodeAttrs(response, version);
                    }

                    auto* attr = response.MutableNode();
                    attr->SetSize(Max(attr->GetSize(), maxWrittenOffset));

                    //
                    // The guest must not cache the attrs if the node has been
                    // invalidated after the request had started.
                    //

                    self->ReplyAttrWithCache(
                        *callContext,
                        response.GetError(),
                        req,
                        response.GetNode(),
                        self->NodeAttrsCache.IsCacheable(ino, version));
                }
            });
}

////////////////////////////////////////////////////////////////////////////////
// extended node attributes

void TFileSystem::SetXAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    TString name,
    TString value,
    int xflags,
    bool clearSetgid)
{
    STORAGE_DEBUG("SetXAttr #" << ino << " name: " << name.Quote()
        << ", value:" << value.Quote()
        << ", flags:" << xflags);

    if (Config->GetExtendedAttributesDisabled()) {
        ReplyError(*callContext, MakeError(E_FS_NOTSUPP), req, ENOSYS);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TSetNodeXAttrRequest>(ino);
    request->SetName(name);
    request->SetValue(value);
    ui32 flags = 0;
    if (xflags & XATTR_CREATE) {
        SetProtoFlag(flags, NProto::TSetNodeXAttrRequest::F_CREATE);
    }
    if (xflags & XATTR_REPLACE) {
        SetProtoFlag(flags, NProto::TSetNodeXAttrRequest::F_REPLACE);
    }
    if (clearSetgid && name == AclAccess) {
        SetProtoFlag(flags, NProto::TSetNodeXAttrRequest::F_CLEAR_SETGID);
    }

    request->SetFlags(flags);

    const auto reqId = callContext->RequestId;
    FSyncQueue->Enqueue(reqId, TNodeId {ino});

    const ui64 cacheVersion =
        GlobalCacheVersion.load(std::memory_order_acquire);

    Session->SetNodeXAttr(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();
            const auto& error = response.GetError();
            self->FSyncQueue->Dequeue(reqId, error, TNodeId {ino});

            if (IsPosixAcl(name) && !HasError(error)) {
                // Setting a POSIX ACL can discard the ACL entirely. It can also
                // change the file mode, so invalidate both cache entries.
                self->InvalidateCachedXAttr(ino, name);
                self->InvalidateCachedNodeAttrs(ino);
            } else {
                self->UpdateXAttrCacheUponSetXAttr(
                    ino,
                    name,
                    value,
                    response.GetVersion(),
                    error,
                    cacheVersion,
                    response.GetXAttrCacheSourceId(),
                    self->GetCacheTTL(response.GetXAttrCacheTTL()));
            }
            if (self->CheckNodeError(*callContext, req, error)) {
                self->ReplyError(*callContext, error, req, 0);
            }
        });
}

void TFileSystem::GetXAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    TString name,
    size_t size)
{
    STORAGE_DEBUG("GetXAttr #" << ino << " " << name.Quote());

    if (Config->GetExtendedAttributesDisabled()) {
        ReplyError(*callContext, MakeError(E_FS_NOTSUPP), req, ENOSYS);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    const auto xattr = XAttrCache.Get(ino, name);
    MetadataCacheStats->CountGetXAttr(xattr.Defined());
    if (xattr) {
        if (xattr->Value) {
            ReplyXAttrInt(*callContext, {}, req, *xattr->Value, size);
        } else {
            ReplyError(
                *callContext,
                ErrorAttributeDoesNotExist(name),
                req,
                ENODATA);
        }
        return;
    }

    auto request = StartRequest<NProto::TGetNodeXAttrRequest>(ino);
    request->SetName(name);

    const ui64 cacheVersion =
        GlobalCacheVersion.load(std::memory_order_acquire);

    Session->GetNodeXAttr(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();
            const auto& error = response.GetError();
            self->UpdateXAttrCache(
                ino,
                name,
                response.GetValue(),
                response.GetVersion(),
                error,
                cacheVersion,
                response.GetXAttrCacheSourceId(),
                self->GetCacheTTL(response.GetXAttrCacheTTL()));
            if (self->CheckNodeError(*callContext, req, error)) {
                self->ReplyXAttrInt(
                    *callContext,
                    error,
                    req,
                    response.GetValue(),
                    size);
            }
        });
}

void TFileSystem::ListXAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    size_t size)
{
    STORAGE_DEBUG("ListXAttr #" << ino);

    if (Config->GetExtendedAttributesDisabled()) {
        ReplyError(*callContext, MakeError(E_FS_NOTSUPP), req, ENOSYS);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TListNodeXAttrRequest>(ino);

    Session->ListNodeXAttr(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            const auto& response = future.GetValue();
            auto self = ptr.lock();
            if (self && self->CheckNodeError(*callContext, req, response.GetError())) {
                TStringBuilder value;
                for (const auto& name: response.GetNames()) {
                    value << name << '\0';
                }

                self->ReplyXAttrInt(
                    *callContext,
                    response.GetError(),
                    req,
                    value,
                    size);
            }
        });
}

void TFileSystem::RemoveXAttr(
    TCallContextPtr callContext,
    fuse_req_t req,
    fuse_ino_t ino,
    TString name)
{
    STORAGE_DEBUG("RemoveXAttr #" << ino << " " << name.Quote());

    if (Config->GetExtendedAttributesDisabled()) {
        ReplyError(*callContext, MakeError(E_FS_NOTSUPP), req, ENOSYS);
        return;
    }

    if (!ValidateNodeId(*callContext, req, ino)) {
        return;
    }

    auto request = StartRequest<NProto::TRemoveNodeXAttrRequest>(ino);
    request->SetName(name);

    const auto reqId = callContext->RequestId;
    FSyncQueue->Enqueue(reqId, TNodeId {ino});

    Session->RemoveNodeXAttr(callContext, std::move(request))
        .Subscribe([=, ptr = weak_from_this()] (const auto& future) {
            auto self = ptr.lock();
            if (!self) {
                return;
            }

            const auto& response = future.GetValue();
            const auto& error = response.GetError();
            self->FSyncQueue->Dequeue(reqId, error, TNodeId {ino});

            if (self->CheckNodeError(*callContext, req, error)) {
                //
                // Also prevents caching the responses to the requests that
                // are in flight.
                //

                self->InvalidateCachedXAttr(ino, name);
                self->InvalidateCachedNodeAttrs(ino);

                self->ReplyError(*callContext, error, req, 0);
            }
        });
}

}   // namespace NCloud::NFileStore::NFuse
