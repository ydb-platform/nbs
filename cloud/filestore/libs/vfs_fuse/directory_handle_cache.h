#pragma once

#include "directory_entry_version_cache.h"
#include "directory_handle_stats.h"
#include "directory_handle_storage.h"

#include <util/generic/size_literals.h>
#include <util/system/spinlock.h>

#include <memory>

namespace NCloud::NFileStore::NFuse {

////////////////////////////////////////////////////////////////////////////////

class TDirectoryHandleCache
{
private:
    TLog Log;

    TAdaptiveLock Lock;
    TDirectoryHandleMap Handles;
    TDirectoryHandleStoragePtr Storage;
    TDirectoryEntryVersionCachePtr DirectoryEntryVersionCache;
    const ui64 ChunkSwitchStatsMinHandleSize;

    TDirectoryHandleModuleStatsPtr Stats;
    const NBlockCodecs::ICodec* CompressionCodec = nullptr;
    const ui64 CompressionThresholdBytes = 200_MB;

public:
    TDirectoryHandleCache(
        TLog log,
        TDirectoryHandleModuleStatsPtr stats,
        TDirectoryHandleStoragePtr storage,
        TDirectoryEntryVersionCachePtr directoryEntryVersionCache,
        ui64 chunkSwitchStatsMinHandleSize);

    bool IsPersistent() const;

    ui64 CreateHandle(fuse_ino_t ino);

    std::shared_ptr<TDirectoryHandle> FindHandle(ui64 handleId);

    void RemoveHandle(ui64 handleId);
    bool RemoveHandle(ui64 handleId, fuse_ino_t ino);
    void ResetHandle(ui64 handleId);
    void AppendChunk(
        ui64 handleId,
        const std::shared_ptr<TDirectoryHandle>& handle,
        const TDirectoryHandleChunk& handleChunk);
    void CompressOldestChunk(const std::shared_ptr<TDirectoryHandle>& handle);

    void Clear();
    void Reset();
};

}   // namespace NCloud::NFileStore::NFuse
