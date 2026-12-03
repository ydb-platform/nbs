#pragma once

#include <cloud/storage/core/libs/filesystem/error.h>

namespace NCloud::NFileStore {

////////////////////////////////////////////////////////////////////////////////

using NFileSystem::ErrorNotSupported;
using NFileSystem::ErrorInvalidNodeType;
using NFileSystem::ErrorInvalidParent;
using NFileSystem::ErrorInvalidTarget;
using NFileSystem::ErrorAlreadyExists;
using NFileSystem::ErrorIsDirectory;
using NFileSystem::ErrorIsNotDirectory;
using NFileSystem::ErrorIsNotEmpty;
using NFileSystem::ErrorIsPreparedForUnlink;
using NFileSystem::ErrorRenameNotSupported;
using NFileSystem::ErrorCrossQuotaDomainRenameNotSupported;
using NFileSystem::ErrorCrossQuotaDomainHardLinkNotSupported;
using NFileSystem::ErrorNameTooLong;
using NFileSystem::ErrorMaxLink;
using NFileSystem::ErrorFileTooBig;
using NFileSystem::ErrorNoSpaceLeft;
using NFileSystem::ErrorCommitIdOverflow;
using NFileSystem::ErrorInvalidArgument;
using NFileSystem::ErrorInvalidHandle;
using NFileSystem::ErrorAttributeDoesNotExist;
using NFileSystem::ErrorAttributeAlreadyExists;
using NFileSystem::ErrorAttributeNameTooLong;
using NFileSystem::ErrorAttributeValueTooBig;
using NFileSystem::ErrorInvalidAttribute;
using NFileSystem::ErrorIncompatibleLocks;
using NFileSystem::ErrorIncompatibleLockType;
using NFileSystem::ErrorIncompatibleLockWhence;
using NFileSystem::ErrorIncompatibleLockOriginLocks;
using NFileSystem::ErrorIncompatibleFileOpenMode;
using NFileSystem::ErrorInvalidSession;
using NFileSystem::ErrorInvalidCheckpoint;
using NFileSystem::ErrorDuplicate;
using NFileSystem::ErrorUnconfirmedDataDeleted;
using NFileSystem::ErrorUnconfirmedDataNotFound;
using NFileSystem::FileStoreErrorToErrno;
using NFileSystem::ErrnoToFileStoreError;

}   // namespace NCloud::NFileStore
