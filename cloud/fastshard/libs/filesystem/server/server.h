#pragma once

#include <cloud/fastshard/libs/filesystem/iface/public.h>

#include <cloud/storage/core/libs/common/startable.h>

#include <util/generic/string.h>

namespace NCloud::NFastShard {

////////////////////////////////////////////////////////////////////////////////

struct IFileSystemServer: public IStartable
{
    // Register a shard under the given filesystem id. Requests with
    // matching FileSystemId will be routed to this shard.
    // Thread-safe; may be called while the server is running.
    virtual void RegisterShard(
        const TString& fileSystemId,
        IFileSystemShardPtr shard,
        ui32 generation) = 0;

    // Unregister a previously registered shard. Subsequent requests
    // for this filesystem id will fail.
    virtual void UnregisterShard(
        const TString& fileSystemId,
        ui32 generation) = 0;
};

using IFileSystemServerPtr = std::shared_ptr<IFileSystemServer>;

IFileSystemServerPtr CreateFileSystemServer(ui16 port);

}   // namespace NCloud::NFastShard
