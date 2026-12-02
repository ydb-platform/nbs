#pragma once

#include "public.h"
#include "request.h"

#include <cloud/filestore/public/api/protos/action.pb.h>
#include <cloud/filestore/public/api/protos/checkpoint.pb.h>
#include <cloud/filestore/public/api/protos/cluster.pb.h>
#include <cloud/filestore/public/api/protos/const.pb.h>
#include <cloud/filestore/public/api/protos/data.pb.h>
#include <cloud/filestore/public/api/protos/fs.pb.h>
#include <cloud/filestore/public/api/protos/locks.pb.h>
#include <cloud/filestore/public/api/protos/node.pb.h>
#include <cloud/filestore/public/api/protos/ping.pb.h>
#include <cloud/filestore/public/api/protos/quota.pb.h>
#include <cloud/filestore/public/api/protos/server.pb.h>
#include <cloud/filestore/public/api/protos/session.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/helpers.h>
#include <cloud/storage/core/libs/common/scoped_handle.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/filesystem/ids.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

using NFileSystem::RootNodeId;

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 InvalidNodeId = NProto::E_INVALID_NODE_ID;
constexpr ui64 InvalidHandle = NProto::E_INVALID_HANDLE;
static_assert(RootNodeId == NProto::E_ROOT_NODE_ID);

// The core E_FS_* codes wrap the same statuses as the protocol ones.
static_assert(STATUS_FROM_CODE(E_FS_IO) == NProto::E_FS_IO);
static_assert(STATUS_FROM_CODE(E_FS_PERM) == NProto::E_FS_PERM);
static_assert(STATUS_FROM_CODE(E_FS_NOENT) == NProto::E_FS_NOENT);
static_assert(STATUS_FROM_CODE(E_FS_NXIO) == NProto::E_FS_NXIO);
static_assert(STATUS_FROM_CODE(E_FS_ACCESS) == NProto::E_FS_ACCESS);
static_assert(STATUS_FROM_CODE(E_FS_EXIST) == NProto::E_FS_EXIST);
static_assert(STATUS_FROM_CODE(E_FS_XDEV) == NProto::E_FS_XDEV);
static_assert(STATUS_FROM_CODE(E_FS_NODEV) == NProto::E_FS_NODEV);
static_assert(STATUS_FROM_CODE(E_FS_NOTDIR) == NProto::E_FS_NOTDIR);
static_assert(STATUS_FROM_CODE(E_FS_ISDIR) == NProto::E_FS_ISDIR);
static_assert(STATUS_FROM_CODE(E_FS_INVAL) == NProto::E_FS_INVAL);
static_assert(STATUS_FROM_CODE(E_FS_FBIG) == NProto::E_FS_FBIG);
static_assert(STATUS_FROM_CODE(E_FS_NOSPC) == NProto::E_FS_NOSPC);
static_assert(STATUS_FROM_CODE(E_FS_ROFS) == NProto::E_FS_ROFS);
static_assert(STATUS_FROM_CODE(E_FS_MLINK) == NProto::E_FS_MLINK);
static_assert(STATUS_FROM_CODE(E_FS_NAMETOOLONG) == NProto::E_FS_NAMETOOLONG);
static_assert(STATUS_FROM_CODE(E_FS_NOTEMPTY) == NProto::E_FS_NOTEMPTY);
static_assert(STATUS_FROM_CODE(E_FS_DQUOT) == NProto::E_FS_DQUOT);
static_assert(STATUS_FROM_CODE(E_FS_STALE) == NProto::E_FS_STALE);
static_assert(STATUS_FROM_CODE(E_FS_REMOTE) == NProto::E_FS_REMOTE);
static_assert(STATUS_FROM_CODE(E_FS_BADHANDLE) == NProto::E_FS_BADHANDLE);
static_assert(STATUS_FROM_CODE(E_FS_NOTSUPP) == NProto::E_FS_NOTSUPP);
static_assert(STATUS_FROM_CODE(E_FS_NOXATTR) == NProto::E_FS_NOXATTR);
static_assert(STATUS_FROM_CODE(E_FS_XATTR2BIG) == NProto::E_FS_XATTR2BIG);
static_assert(STATUS_FROM_CODE(E_FS_WOULDBLOCK) == NProto::E_FS_WOULDBLOCK);
static_assert(STATUS_FROM_CODE(E_FS_NOLCK) == NProto::E_FS_NOLCK);
static_assert(STATUS_FROM_CODE(E_FS_RANGE) == NProto::E_FS_RANGE);
static_assert(
    STATUS_FROM_CODE(E_FS_INVALID_SESSION) == NProto::E_FS_INVALID_SESSION);
static_assert(STATUS_FROM_CODE(E_FS_OUT_OF_SPACE) == NProto::E_FS_OUT_OF_SPACE);
static_assert(STATUS_FROM_CODE(E_FS_THROTTLED) == NProto::E_FS_THROTTLED);

constexpr ui32 MaxLink = NProto::E_FS_LIMITS_LINK;
constexpr ui32 MaxName = NProto::E_FS_LIMITS_NAME;
constexpr ui32 MaxPath = NProto::E_FS_LIMITS_PATH;
constexpr ui32 MaxSymlink = NProto::E_FS_LIMITS_SYMLINK;
constexpr ui64 MaxNodes = static_cast<ui32>(NProto::E_FS_LIMITS_INODES);
constexpr ui64 MaxXAttrName = NProto::E_FS_LIMITS_XATTR_NAME;
constexpr ui64 MaxXAttrValue = NProto::E_FS_LIMITS_XATTR_VALUE;
constexpr ui32 MaxQuotas = NProto::E_FS_LIMITS_QUOTAS;
constexpr ui32 MaxQuotaName = NProto::E_FS_LIMITS_QUOTA_NAME;

////////////////////////////////////////////////////////////////////////////////

constexpr bool HasFlag(ui32 flags, ui32 value)
{
    return flags & ProtoFlag(value);
}

////////////////////////////////////////////////////////////////////////////////

std::pair<ui32, int> SystemFlagsToHandle(int flags);

int HandleFlagsToSystem(ui32 flags);
TString HandleFlagsToString(ui32 flags);

ui32 SystemFlagsToRename(int flags);
int RenameFlagsToSystem(ui32 flags);
TString RenameFlagsToString(ui32 flags);

ui32 SystemFlagsToFallocate(int flags);
int FallocateFlagsToSystem(ui32 flags);
TString FallocateFlagsToString(ui32 flags);

////////////////////////////////////////////////////////////////////////////////

struct IFileStore
{
    virtual ~IFileStore() = default;

#define FILESTORE_DECLARE_METHOD(name, ...)                                    \
    virtual NThreading::TFuture<NProto::T##name##Response> name(               \
        TCallContextPtr callContext,                                           \
        std::shared_ptr<NProto::T##name##Request> request) = 0;                \
// FILESTORE_DECLARE_METHOD

    FILESTORE_DATA_SERVICE(FILESTORE_DECLARE_METHOD)

#undef FILESTORE_DECLARE_METHOD
};

////////////////////////////////////////////////////////////////////////////////

struct IFileStoreService
    : public IFileStore
    , public IStartable
{
    virtual ~IFileStoreService() = default;

#define FILESTORE_DECLARE_METHOD(name, ...)                                    \
    virtual NThreading::TFuture<NProto::T##name##Response> name(               \
        TCallContextPtr callContext,                                           \
        std::shared_ptr<NProto::T##name##Request> request) = 0;                \
// FILESTORE_DECLARE_METHOD

    FILESTORE_CONTROL_SERVICE(FILESTORE_DECLARE_METHOD)

#undef FILESTORE_DECLARE_METHOD
};

////////////////////////////////////////////////////////////////////////////////

struct IShmControl
    : public IStartable
{
    virtual ~IShmControl() = default;

#define FILESTORE_DECLARE_SHM_METHOD(name, ...)                                \
    virtual NThreading::TFuture<NProto::T##name##Response> name(               \
        TCallContextPtr callContext,                                           \
        std::shared_ptr<NProto::T##name##Request> request) = 0;                \
// FILESTORE_DECLARE_SHM_METHOD

    FILESTORE_SHARED_MEMORY_METHODS(FILESTORE_DECLARE_SHM_METHOD)

#undef FILESTORE_DECLARE_SHM_METHOD
};

////////////////////////////////////////////////////////////////////////////////

struct IFileStoreEndpoints
    : public IStartable
{
    virtual ~IFileStoreEndpoints() = default;

    virtual IFileStoreServicePtr GetEndpoint(const TString& name) = 0;
};

////////////////////////////////////////////////////////////////////////////////

std::optional<NProto::ELockType> FcntlModesToLockType(int source);
std::optional<NProto::ELockType> FlockModesToLockType(int source);
i16 LockTypeToFcntlMode(NProto::ELockType source);
i32 LockTypeToFlockMode(NProto::ELockType source);

}   // namespace NCloud::NFileStore
