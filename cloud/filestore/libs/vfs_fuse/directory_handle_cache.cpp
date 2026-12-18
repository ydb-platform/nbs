#include "directory_handle_cache.h"

#include <util/random/random.h>


namespace NCloud::NFileStore::NFuse {

namespace {
const NBlockCodecs::ICodec* FindCodec()
{
    const char* codecName = "snappy";
    const NBlockCodecs::ICodec* codec = nullptr;
    try {
        codec = NBlockCodecs::Codec(codecName);
    } catch (const NBlockCodecs::TNotFound&) {
        ythrow NCloud::TServiceError(NCloud::E_ARGUMENT)
            << "Unknown compression codec " << codecName;
    }
    return codec;
}
}   // namespace

////////////////////////////////////////////////////////////////////////////////

TDirectoryHandleCache::TDirectoryHandleCache(
    TLog log,
    TDirectoryHandleModuleStatsPtr stats,
    TDirectoryHandleStoragePtr storage,
    TDirectoryEntryVersionCachePtr directoryEntryVersionCache,
    ui64 chunkSwitchStatsMinHandleSize)
    : Log(std::move(log))
    , Storage(std::move(storage))
    , DirectoryEntryVersionCache(std::move(directoryEntryVersionCache))
    , ChunkSwitchStatsMinHandleSize(chunkSwitchStatsMinHandleSize)
    , Stats(std::move(stats))
    , CompressionCodec(FindCodec())
{
    if (Storage) {
        Storage->LoadHandles(Handles);
        for (const auto& [_, handle]: Handles) {
            handle->AttachStats(Stats, ChunkSwitchStatsMinHandleSize);
            if (DirectoryEntryVersionCache) {
                DirectoryEntryVersionCache->RegisterHandle(handle->Index);
            }
        }
    }
}

bool TDirectoryHandleCache::IsPersistent() const
{
    return Storage != nullptr;
}

ui64 TDirectoryHandleCache::CreateHandle(fuse_ino_t ino)
{
    ui64 handleId = 0;
    auto handle = std::make_shared<TDirectoryHandle>(ino);

    with_lock (Lock) {
        do {
            handleId = RandomNumber<ui64>();
        } while (!Handles.try_emplace(handleId, handle).second);

        handle->AttachStats(Stats, ChunkSwitchStatsMinHandleSize);

        if (DirectoryEntryVersionCache) {
            DirectoryEntryVersionCache->RegisterHandle(ino);
        }

        if (Storage) {
            Storage->StoreHandle(
                handleId,
                *handle,
                TDirectoryHandleChunk{.Index = ino});
        }
    }

    return handleId;
}

std::shared_ptr<TDirectoryHandle> TDirectoryHandleCache::FindHandle(
    ui64 handleId)
{
    with_lock (Lock) {
        auto it = Handles.find(handleId);
        return it != Handles.end() ? it->second : nullptr;
    }
}

void TDirectoryHandleCache::RemoveHandle(ui64 handleId)
{
    with_lock (Lock) {
        auto it = Handles.find(handleId);
        if (it != Handles.end()) {
            const fuse_ino_t ino = it->second->Index;
            it->second->DetachStats();
            Handles.erase(it);
            if (DirectoryEntryVersionCache) {
                DirectoryEntryVersionCache->UnregisterHandle(ino);
            }
        }

        if (Storage) {
            Storage->RemoveHandle(handleId);
        }
    }
}

bool TDirectoryHandleCache::RemoveHandle(ui64 handleId, fuse_ino_t ino)
{
    bool isConsistent = true;

    with_lock (Lock) {
        auto it = Handles.find(handleId);
        if (it != Handles.end()) {
            const fuse_ino_t handleIno = it->second->Index;
            isConsistent = handleIno == ino;

            it->second->DetachStats();
            Handles.erase(it);
            if (DirectoryEntryVersionCache) {
                DirectoryEntryVersionCache->UnregisterHandle(handleIno);
            }
        }

        if (Storage) {
            Storage->RemoveHandle(handleId);
        }
    }

    return isConsistent;
}

void TDirectoryHandleCache::ResetHandle(ui64 handleId)
{
    // Rewinddir is rare, locking is fine here.
    with_lock (Lock) {
        auto it = Handles.find(handleId);
        if (it == Handles.end()) {
            return;
        }

        it->second->ResetContent();

        if (Storage) {
            Storage->ResetHandle(handleId);
        }
    }
}

void TDirectoryHandleCache::AppendChunk(
    ui64 handleId,
    const std::shared_ptr<TDirectoryHandle>& handle,
    const TDirectoryHandleChunk& handleChunk)
{
    if (Storage) {
        Storage->UpdateHandle(handleId, *handle, handleChunk);
    }
}

void TDirectoryHandleCache::CompressOldestChunk(
    const std::shared_ptr<TDirectoryHandle>& handle)
{
    if (!CompressionCodec) {
        return;
    }

    if (Stats->GetCacheSize() < CompressionThresholdBytes) {
        return;
    }

    handle->CompressOldestChunk(CompressionCodec);
}

void TDirectoryHandleCache::Clear()
{
    with_lock (Lock) {
        STORAGE_DEBUG("clear directory cache of size %lu", Handles.size());
        for (const auto& [_, handle]: Handles) {
            handle->DetachStats();
            if (DirectoryEntryVersionCache) {
                DirectoryEntryVersionCache->UnregisterHandle(handle->Index);
            }
        }
        Handles.clear();
    }
}

void TDirectoryHandleCache::Reset()
{
    with_lock (Lock) {
        STORAGE_DEBUG("reset directory cache of size %lu", Handles.size());
        for (const auto& [_, handle]: Handles) {
            handle->DetachStats();
            if (DirectoryEntryVersionCache) {
                DirectoryEntryVersionCache->UnregisterHandle(handle->Index);
            }
        }
        Handles.clear();

        if (Storage) {
            Storage->Clear();
        }
    }
}

}   // namespace NCloud::NFileStore::NFuse
