#include "persistent_state_config.h"

#include <cloud/filestore/libs/endpoint_vhost/config.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NDaemon {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TString> ResolvePersistentStateDirectoryPath(
    const NVhost::TVhostServiceConfig& config)
{
    const TString persistentStateDirectoryPath =
        config.GetPersistentStateDirectoryPath();
    const TString handleOpsQueuePath = config.GetHandleOpsQueuePath();
    const TString writeBackCachePath = config.GetWriteBackCachePath();
    const TString directoryHandlesStoragePath =
        config.GetDirectoryHandlesStoragePath();

    TString result = persistentStateDirectoryPath;
    for (const auto* path:
         {&handleOpsQueuePath,
          &writeBackCachePath,
          &directoryHandlesStoragePath})
    {
        if (path->empty()) {
            continue;
        }
        if (!result.empty() && result != *path) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Persistent state paths differ: "
                       "PersistentStateDirectoryPath="
                    << persistentStateDirectoryPath.Quote()
                    << ", HandleOpsQueuePath=" << handleOpsQueuePath.Quote()
                    << ", WriteBackCachePath=" << writeBackCachePath.Quote()
                    << ", DirectoryHandlesStoragePath="
                    << directoryHandlesStoragePath.Quote());
        }
        result = *path;
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NCloud::NFileStore::NDaemon
