#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>

namespace NCloud::NFileSystem {

////////////////////////////////////////////////////////////////////////////////

//
// Common.
//

NProto::TError ErrorNotSupported(const TString& message = {});
NProto::TError ErrorInvalidNodeType(ui64 nodeId);

//
// Nodes.
//

NProto::TError ErrorInvalidParent(ui64 nodeId);
NProto::TError ErrorInvalidTarget(ui64 nodeId, const TString& name = {});
NProto::TError ErrorAlreadyExists(const TString& path);
NProto::TError ErrorAlreadyExists(ui64 nodeId);

//
// Directories.
//

NProto::TError ErrorIsDirectory(ui64 nodeId);
NProto::TError ErrorIsNotDirectory(ui64 nodeId);
NProto::TError ErrorIsNotEmpty(ui64 nodeId);
NProto::TError ErrorIsPreparedForUnlink(ui64 nodeId);
NProto::TError ErrorRenameNotSupported(ui64 parentId, ui64 newParentId);
NProto::TError ErrorCrossQuotaDomainRenameNotSupported(
    ui64 parentId,
    ui64 newParentId);
NProto::TError ErrorCrossQuotaDomainHardLinkNotSupported(
    ui64 parentId,
    ui64 targetId);

//
// Limits.
//

NProto::TError ErrorNameTooLong(const TString& name);
NProto::TError ErrorMaxLink(ui64 nodeId);
NProto::TError ErrorFileTooBig();
NProto::TError ErrorNoSpaceLeft();
NProto::TError ErrorCommitIdOverflow();

//
// Arguments.
//

NProto::TError ErrorInvalidArgument();
NProto::TError ErrorInvalidArgument(const TString& reason);
NProto::TError ErrorInvalidHandle();
NProto::TError ErrorInvalidHandle(ui64 handle);

//
// XAttributes.
//

NProto::TError ErrorAttributeDoesNotExist(const TString& name);
NProto::TError ErrorAttributeAlreadyExists(const TString& name);
NProto::TError ErrorAttributeNameTooLong(const TString& name);
NProto::TError ErrorAttributeValueTooBig(const TString& name);
NProto::TError ErrorInvalidAttribute(const TString& name);

//
// Locks.
//

NProto::TError ErrorIncompatibleLocks();
NProto::TError ErrorIncompatibleLockType(int type);
NProto::TError ErrorIncompatibleLockWhence(int whence);
NProto::TError ErrorIncompatibleLockOriginLocks();
NProto::TError ErrorIncompatibleFileOpenMode();

//
// Session.
//

NProto::TError ErrorInvalidSession(
    const TString& clientId,
    const TString& sessionId,
    ui64 sessionSeqNo);
NProto::TError ErrorInvalidCheckpoint(const TString& checkpointId);
NProto::TError ErrorDuplicate();

//
// UnconfirmedData.
//

NProto::TError ErrorUnconfirmedDataDeleted();
NProto::TError ErrorUnconfirmedDataNotFound();

////////////////////////////////////////////////////////////////////////////////

int FileStoreErrorToErrno(int error);
int ErrnoToFileStoreError(int error);

}   // namespace NCloud::NFileSystem
