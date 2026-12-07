#pragma once

#include <util/system/defaults.h>

#include <memory>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct IFileSystemShard;
using IFileSystemShardPtr = std::shared_ptr<IFileSystemShard>;

struct IFileSystemShardFactory;
using IFileSystemShardFactoryPtr = std::shared_ptr<IFileSystemShardFactory>;

}   // namespace NCloud::NFastShard
