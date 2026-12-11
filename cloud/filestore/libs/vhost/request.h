#pragma once

#include <library/cpp/threading/future/future.h>

#include <contrib/libs/linux-headers/linux/fuse.h>

#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

#include <sys/stat.h>

namespace NCloud::NFileStore::NVhost {

////////////////////////////////////////////////////////////////////////////////

struct TDeleter
{
    template <typename T>
    void operator()(T* ptr) const
    {
        ptr->~T();
        ::operator delete(reinterpret_cast<void*>(ptr));
    }
};

template <typename THeader, typename TBody, bool isVoid>
struct TRequestBuffer
{
    using TSelf = TRequestBuffer<THeader, TBody, isVoid>;
    using TPtr = std::unique_ptr<TSelf, TDeleter>;

    THeader Header;
    TBody Body;

    explicit TRequestBuffer(size_t len)
    {
        Zero(*this);
        Header.len = len;
    }

    [[nodiscard]] void* Data() const
    {
        return const_cast<void*>(reinterpret_cast<const void*>(this + 1));
    }

    static auto Create(size_t dataSize = 0)
    {
        size_t len = sizeof(TSelf) + dataSize;
        void* buffer = ::operator new(len);
        return TPtr {
            new (buffer) TSelf(len)
        };
    }
};

template <typename THeader, typename TBody>
struct TRequestBuffer<THeader, TBody, true>
{
    using TSelf = TRequestBuffer<THeader, TBody, true>;
    using TPtr = std::unique_ptr<TSelf, TDeleter>;

    THeader Header;

    explicit TRequestBuffer(size_t len)
    {
        Zero(*this);
        Header.len = len;
    }

    [[nodiscard]] void* Data() const
    {
        return const_cast<void*>(reinterpret_cast<const void*>(this + 1));
    }

    static auto Create(size_t dataSize = 0)
    {
        size_t len = sizeof(TSelf) + dataSize;
        void* buffer = ::operator new(len);
        return TPtr {
            new (buffer) TSelf(len)
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

template<typename TInPayload, typename TOutPayload, typename TResult>
struct TRequestBase
{
    using TIn = TRequestBuffer<fuse_in_header, TInPayload, std::is_void<TInPayload>::value>;
    using TOut = TRequestBuffer<fuse_out_header, TOutPayload, std::is_void<TOutPayload>::value>;

    TIn::TPtr In = TIn::Create();
    TOut::TPtr Out = TOut::Create();

    NThreading::TPromise<TResult> Result = NThreading::NewPromise<TResult>();

    virtual ~TRequestBase() = default;

    void OnCompletion()
    {
        if (Out->Header.unique != In->Header.unique) {
            Result.SetException(TStringBuilder() << "Header.unique mismatch: "
                << Out->Header.unique << " != " << In->Header.unique);
            return;
        }
        if (Out->Header.error) {
            Result.SetException(
                std::make_exception_ptr(TSystemError(-Out->Header.error)));
            return;
        }

        SetResult();
    }

    virtual void SetResult() = 0;
};

template<typename TInPayload, typename TOutPayload>
struct TRequestBase<TInPayload, TOutPayload, void>
{
    using TIn = TRequestBuffer<fuse_in_header, TInPayload, std::is_void<TInPayload>::value>;
    using TOut = TRequestBuffer<fuse_out_header, TOutPayload, std::is_void<TOutPayload>::value>;

    TIn::TPtr In = TIn::Create();
    TOut::TPtr Out = TOut::Create();

    NThreading::TPromise<void> Result = NThreading::NewPromise();

    void OnCompletion()
    {
        if (Out->Header.error) {
            Result.SetException(
                std::make_exception_ptr(TSystemError(-Out->Header.error)));
            return;
        }

        Result.SetValue();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TInitRequest
    : public TRequestBase<fuse_init_in, fuse_init_out, void>
{
    static constexpr int DefaultFlags =
        FUSE_ASYNC_READ | FUSE_POSIX_LOCKS | FUSE_ATOMIC_O_TRUNC |
        FUSE_EXPORT_SUPPORT | FUSE_BIG_WRITES | FUSE_DONT_MASK |
        FUSE_SPLICE_WRITE | FUSE_SPLICE_MOVE | FUSE_SPLICE_READ |
        FUSE_FLOCK_LOCKS | FUSE_HAS_IOCTL_DIR | FUSE_AUTO_INVAL_DATA |
        FUSE_DO_READDIRPLUS | FUSE_READDIRPLUS_AUTO | FUSE_ASYNC_DIO |
        FUSE_WRITEBACK_CACHE | FUSE_NO_OPEN_SUPPORT |
        FUSE_PARALLEL_DIROPS | FUSE_HANDLE_KILLPRIV | FUSE_POSIX_ACL |
        FUSE_ABORT_ERROR | FUSE_MAX_PAGES | FUSE_CACHE_SYMLINKS |
        FUSE_NO_OPENDIR_SUPPORT | FUSE_EXPLICIT_INVAL_DATA;

    explicit TInitRequest(int flags = DefaultFlags)
    {
        In->Header.opcode = FUSE_INIT;
        In->Body.major = FUSE_KERNEL_VERSION;
        In->Body.minor = FUSE_KERNEL_MINOR_VERSION;
        In->Body.flags = flags;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TDestroyRequest
    : public TRequestBase<void, void, void>
{
    TDestroyRequest()
    {
        In->Header.opcode = FUSE_DESTROY;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TCreateOutData
{
    fuse_entry_out Entry;
    fuse_open_out Open;
};

struct TCreateHandleRequest
    : public TRequestBase<fuse_create_in, TCreateOutData, ui64>
{
    TCreateHandleRequest(const TString& name, ui64 nodeId)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_CREATE;
        In->Header.nodeid = nodeId;
        strcpy((char*)In->Data(), name.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.Open.fh);
    }
};

struct TOpenHandleRequest
    : public TRequestBase<fuse_open_in, fuse_open_out, ui64>
{
    explicit TOpenHandleRequest(ui64 nodeId)
    {
        In->Header.opcode = FUSE_OPEN;
        In->Header.nodeid = nodeId;
        In->Body.flags = 0;
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.fh);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TLookupRequest
    : public TRequestBase<char[4096], fuse_entry_out, ui64>
{
    TLookupRequest(const TString& name, ui64 nodeId)
    {
        Y_ABORT_UNLESS(name.size() < 4096);

        In->Header.opcode = FUSE_LOOKUP;
        In->Header.nodeid = nodeId;
        strcpy(In->Body, name.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.nodeid);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TMkDirRequest
    : public TRequestBase<fuse_mkdir_in, fuse_entry_out, ui64>
{
    TMkDirRequest(const TString& name, ui64 parentNodeId, ui32 mode = 0755)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_MKDIR;
        In->Header.nodeid = parentNodeId;
        In->Body.mode = mode;
        strcpy((char*)In->Data(), name.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.nodeid);
    }
};

struct TMkNodeRequest
    : public TRequestBase<fuse_mknod_in, fuse_entry_out, ui64>
{
    TMkNodeRequest(
            const TString& name,
            ui64 parentNodeId,
            ui32 mode = S_IFREG | 0644,
            ui32 rdev = 0)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_MKNOD;
        In->Header.nodeid = parentNodeId;
        In->Body.mode = mode;
        In->Body.rdev = rdev;
        strcpy((char*)In->Data(), name.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.nodeid);
    }
};

struct TSymLinkRequest
    : public TRequestBase<void, fuse_entry_out, ui64>
{
    TSymLinkRequest(
            const TString& name,
            const TString& target,
            ui64 parentNodeId)
    {
        In = TIn::Create(name.size() + target.size() + 2);
        In->Header.opcode = FUSE_SYMLINK;
        In->Header.nodeid = parentNodeId;

        char* data = static_cast<char*>(In->Data());
        strcpy(data, name.c_str());
        strcpy(data + name.size() + 1, target.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.nodeid);
    }
};

struct TLinkRequest
    : public TRequestBase<fuse_link_in, fuse_entry_out, ui64>
{
    TLinkRequest(const TString& name, ui64 nodeId, ui64 parentNodeId)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_LINK;
        In->Header.nodeid = parentNodeId;
        In->Body.oldnodeid = nodeId;
        strcpy((char*)In->Data(), name.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.nodeid);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TAllocateRequest
    : public TRequestBase<fuse_fallocate_in, void, void>
{
    TAllocateRequest(ui64 nodeId, ui64 handle, ui64 offset, ui64 size)
    {
        In->Header.opcode = FUSE_FALLOCATE;
        In->Header.nodeid = nodeId;
        In->Body.fh = handle;
        In->Body.offset = offset;
        In->Body.length = size;
        In->Body.mode = 0;
        In->Body.padding = 0;
    }
};

struct TWriteRequest
    : public TRequestBase<fuse_write_in, fuse_write_out, ui32>
{
    TWriteRequest(ui64 nodeId, ui64 handle, ui64 offset, TStringBuf buffer)
    {
        In = TIn::Create(buffer.size());
        In->Header.opcode = FUSE_WRITE;
        In->Header.nodeid = nodeId;
        In->Body.fh = handle;
        In->Body.offset = offset;
        In->Body.size = buffer.size();
        memcpy(In->Data(), buffer.data(), buffer.size());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.size);
    }
};

struct TReadRequest
    : public TRequestBase<fuse_read_in, ui32, ui32>
{
    TReadRequest(ui64 nodeId, ui64 handle, ui64 offset, ui64 size)
    {
        In->Header.opcode = FUSE_READ;
        In->Header.nodeid = nodeId;
        In->Body.fh = handle;
        In->Body.offset = offset;
        In->Body.size = size;

        Out = TOut::Create(size);
    }

    void SetResult() override
    {
        if (Out->Header.len == 0) {
            Result.SetException("Empty result");
        } else {
            Result.SetValue(Out->Header.len - sizeof(Out->Header));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TOpenDirRequest
    : public TRequestBase<fuse_open_in, fuse_open_out, ui64>
{
    TOpenDirRequest(ui64 nodeId)
    {
        In->Header.opcode = FUSE_OPENDIR;
        In->Header.nodeid = nodeId;
        In->Body.flags = 0;
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.fh);
    }
};

struct TReadDirRequest
    : public TRequestBase<fuse_read_in, void, ui32>
{
    TReadDirRequest(ui64 nodeId, ui64 fh, ui64 offset = 0, ui32 size = 4096)
    {
        In->Header.opcode = FUSE_READDIRPLUS;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
        In->Body.offset = offset;
        In->Body.size = size;

        Out = TOut::Create(size);
    }

    void SetResult() override
    {
        if (Out->Header.len == 0) {
            Result.SetException("Empty result");
        } else {
            Result.SetValue(Out->Header.len - sizeof(Out->Header));
        }
    }
};

struct TReleaseDirRequest
    : public TRequestBase<fuse_release_in, void, void>
{
    TReleaseDirRequest(ui64 nodeId, ui64 fh)
    {
        In->Header.opcode = FUSE_RELEASEDIR;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TForgetRequest
    : public TRequestBase<fuse_forget_in, void, void>
{
    TForgetRequest(ui64 nodeId, ui64 c)
    {
        In->Header.opcode = FUSE_FORGET;
        In->Header.nodeid = nodeId;
        In->Body.nlookup = c;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TInterruptRequest
    : public TRequestBase<fuse_interrupt_in, void, void>
{
    TInterruptRequest(ui64 reqId)
    {
        In->Header.opcode = FUSE_INTERRUPT;
        In->Body.unique = reqId;
    }
};

// will cause reply_error from do_interrupt
struct TBrokenInterruptRequest
    : public TRequestBase<void, void, void>
{
    TBrokenInterruptRequest(int reqId)
    {
        Y_UNUSED(reqId);
        In->Header.opcode = FUSE_INTERRUPT;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TAcquireLockRequest
    : public TRequestBase<fuse_lk_in, void, void>
{
    TAcquireLockRequest(ui64 flags, ui64 type, bool setlkw = true)
    {
        In->Header.opcode = setlkw ? FUSE_SETLKW : FUSE_SETLK;
        // possible flags FUSE_LK_FLOCK
        In->Body.lk_flags = flags;
        In->Body.lk.type = type;
    }
};

struct TTestLockRequest
    : public TRequestBase<fuse_lk_in, fuse_lk_out, fuse_file_lock>
{
    TTestLockRequest(ui64 flags, ui64 type, ui64 start, ui64 end)
    {
        In->Header.opcode = FUSE_GETLK;
        In->Body.lk_flags = flags;
        In->Body.lk.type = type;
        In->Body.lk.start = start;
        In->Body.lk.end = end;
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body.lk);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TGetXAttrValueRequest
    : public TRequestBase<fuse_getxattr_in, char[4096], TString>
{
    TGetXAttrValueRequest(const TString& attr, ui64 nodeId)
    {
        Y_ABORT_UNLESS(attr.size() < 4096);

        In = TIn::Create(attr.size() + 1);
        In->Header.opcode = FUSE_GETXATTR;
        In->Header.nodeid = nodeId;
        In->Body.size = 4096;
        strcpy((char*)In->Data(), attr.c_str());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Body);
    }
};

// See https://lists.gnu.org/archive/html/qemu-devel/2021-06/msg06153.html
struct fuse_setxattr_in_compat {
    uint32_t size;
    uint32_t flags;
};

template <typename TPayload>
struct TSetXAttrValueRequestBase
    : public TRequestBase<TPayload, void, ui32>
{
    using TBase = TRequestBase<TPayload, void, ui32>;
    using TBase::In;
    using TBase::Out;
    using TBase::Result;

    TSetXAttrValueRequestBase(
        const TString& name,
        const TString& value,
        ui64 nodeId)
    {
        In = TBase::TIn::Create(name.size() + 1 + value.size());
        In->Header.opcode = FUSE_SETXATTR;
        In->Header.nodeid = nodeId;
        In->Body.size = value.size();
        char* data = static_cast<char*>(In->Data());
        strcpy(data, name.c_str());
        // memcpy is used because value may contain zeros.
        memcpy(data + name.size() + 1, value.data(), value.size());
    }

    void SetResult() override
    {
        Result.SetValue(Out->Header.error);
    }
};

using TSetXAttrValueRequest =
    TSetXAttrValueRequestBase<fuse_setxattr_in_compat>;
using TSetXAttrValueExtRequest = TSetXAttrValueRequestBase<fuse_setxattr_in>;

////////////////////////////////////////////////////////////////////////////////

struct TReleaseRequest
    : public TRequestBase<fuse_release_in, void, void>
{
    TReleaseRequest(ui64 nodeId, ui64 fh, int flags)
    {
        In->Header.opcode = FUSE_RELEASE;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
        In->Body.flags = flags;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFsyncRequest
    : public TRequestBase<fuse_fsync_in, void, void>
{
    TFsyncRequest(ui64 nodeId, ui64 fh, bool datasync)
    {
        In->Header.opcode = FUSE_FSYNC;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
        In->Body.fsync_flags = datasync;
    }
};

struct TFsyncDirRequest
    : public TRequestBase<fuse_fsync_in, void, void>
{
    TFsyncDirRequest(ui64 nodeId, ui64 fh, bool datasync)
    {
        In->Header.opcode = FUSE_FSYNCDIR;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
        In->Body.fsync_flags = datasync;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFlushRequest
    : public TRequestBase<fuse_flush_in, void, void>
{
    TFlushRequest(ui64 nodeId, ui64 fh)
    {
        In->Header.opcode = FUSE_FLUSH;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TGetAttrRequest
    : public TRequestBase<fuse_getattr_in, fuse_attr_out, void>
{
    explicit TGetAttrRequest(ui64 nodeId)
    {
        In->Header.opcode = FUSE_GETATTR;
        In->Header.nodeid = nodeId;
        In->Body.getattr_flags = 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TSetAttrRequest
    : public TRequestBase<fuse_setattr_in, fuse_attr_out, void>
{
    explicit TSetAttrRequest(ui64 nodeId, ui64 fh)
    {
        In->Header.opcode = FUSE_SETATTR;
        In->Header.nodeid = nodeId;
        In->Body.fh = fh;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TUnlinkRequest
    : public TRequestBase<void, void, void>
{
    TUnlinkRequest(const TString& name, ui64 parentNodeId)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_UNLINK;
        In->Header.nodeid = parentNodeId;
        strcpy((char*)In->Data(), name.c_str());
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TRmDirRequest
    : public TRequestBase<void, void, void>
{
    TRmDirRequest(const TString& name, ui64 parentNodeId)
    {
        In = TIn::Create(name.size() + 1);
        In->Header.opcode = FUSE_RMDIR;
        In->Header.nodeid = parentNodeId;
        char* data = static_cast<char*>(In->Data());
        strcpy(data, name.c_str());
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TRenameRequest
    : public TRequestBase<fuse_rename_in, void, void>
{
    TRenameRequest(
        const TString& name,
        ui64 parentNodeId,
        const TString& newName,
        ui64 newParentNodeId)
    {
        In = TIn::Create(name.size() + 1 + newName.size() + 1);
        In->Header.opcode = FUSE_RENAME;
        In->Header.nodeid = parentNodeId;
        In->Body.newdir = newParentNodeId;

        char* data = static_cast<char*>(In->Data());
        strcpy(data, name.c_str());
        strcpy(data + name.size() + 1, newName.c_str());
    }
};

}   // namespace NCloud::NFileStore::NVhost
