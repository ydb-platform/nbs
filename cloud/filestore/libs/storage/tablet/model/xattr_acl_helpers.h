#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <cloud/storage/core/libs/common/error.h>

#include <sys/stat.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

enum class EXattrAclType {
    Undefined,
    Extended,
    Minimal,
    // A header-only value is equivalent to the absence of an ACL.
    HeaderOnly
};

struct TNodeXattrAcl {
    TString Acl;
    ui32 Mode = 0;
    EXattrAclType Type = EXattrAclType::Undefined;
};

enum class EPosixAclOperation {
    Inherit,
    Chmod,
    DeriveMode,
};

TResultOrError<TNodeXattrAcl> ReconcilePosixAclWithMode(
    const TString& xattrAcl,
    const ui32 srcMode,
    EPosixAclOperation operation);

inline TResultOrError<TNodeXattrAcl> GetChildXattrAcl(
    const TString& xattrAcl,
    const ui32 mode)
{
    return ReconcilePosixAclWithMode(
        xattrAcl,
        mode,
        EPosixAclOperation::Inherit);
}

inline TResultOrError<TNodeXattrAcl> RewriteXattrAclPermByMode(
    const TString& xattrAcl, const ui32 mode)
{
    return ReconcilePosixAclWithMode(
        xattrAcl,
        mode,
        EPosixAclOperation::Chmod);
}

inline TResultOrError<TNodeXattrAcl> GetModeByXattrAcl(const TString& xattrAcl)
{
    return ReconcilePosixAclWithMode(
        xattrAcl,
        S_IRWXU | S_IRWXG | S_IRWXO,
        EPosixAclOperation::DeriveMode);
}

constexpr TStringBuf PosixAclAccessXAttr = "system.posix_acl_access";
constexpr TStringBuf PosixAclDefaultXAttr = "system.posix_acl_default";

inline bool IsPosixAcl(const TString& name)
{
    return name == PosixAclAccessXAttr || name == PosixAclDefaultXAttr;
}

}   // namespace NCloud::NFileStore::NStorage
