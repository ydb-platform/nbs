#pragma once

#include <cloud/storage/core/libs/filesystem/range_locks.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using NFileSystem::ELockMode;
using NFileSystem::ELockOrigin;
using NFileSystem::TLockIncompatibleInfo;
using NFileSystem::TLockRange;
using NFileSystem::TRangeLockOperationResult;
using NFileSystem::TRangeLocks;

}   // namespace NCloud::NFileStore::NStorage
