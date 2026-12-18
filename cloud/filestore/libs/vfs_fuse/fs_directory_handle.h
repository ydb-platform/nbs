#pragma once

#include "public.h"

#include "directory_handle_stats.h"
#include "fs.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/blockcodecs/core/codecs.h>

#include <util/generic/buffer.h>
#include <util/generic/map.h>
#include <util/stream/buffer.h>
#include <util/stream/mem.h>
#include <util/system/mutex.h>

namespace NCloud::NFileStore::NFuse {

////////////////////////////////////////////////////////////////////////////////

using namespace NCloud::NFileStore::NVFS;

using TBufferPtr = std::shared_ptr<TBuffer>;

struct TDirectoryContent
{
    TBufferPtr Content = nullptr;
    size_t Offset = 0; // Offset in the Content buffer
    size_t MaxSize = 0; // Max response size as requested by FUSE
    // GlobalCacheVersion starts from 1
    // so this starting value is used to identify values
    // recovered after restart from persistent storage
    ui64 CacheVersion = 0;

    const char* GetData() const
    {
        return Content ? Content->Data() + Offset : nullptr;
    }

    size_t GetSize() const
    {
        return Content ? Min(MaxSize, Content->Size() - Offset) : 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TDirectoryHandleChunk
{
    std::optional<ui64> Key;
    ui64 UpdateVersion = 0;
    ui64 Index = 0;
    TString Cookie;
    TDirectoryContent DirectoryContent;

    void Serialize(TBufferOutput& output) const;
    static std::optional<TDirectoryHandleChunk> Deserialize(
        TMemoryInput& input);

    size_t GetSerializedSize() const;
};

////////////////////////////////////////////////////////////////////////////////

struct TDirectoryHandleStats
{
    size_t SerializedSize = 0;
    size_t ChunkCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TReadContentResult
{
    enum class EStatus
    {
        // Offset is inside cached content; reply with DirectoryContent.
        Hit,
        // Offset is at the end of cached content and the listing has a
        // cookie; fetch the next page with ListNodes.
        Miss,
        // Offset is at or past the end of cached content and the listing has
        // no cookie, so there is nothing left; reply with an empty buffer to
        // end the directory stream.
        Eof
    };
    EStatus Status = EStatus::Miss;
    TDirectoryContent DirectoryContent;
};

////////////////////////////////////////////////////////////////////////////////

class TDirectoryHandle
{
private:
    struct TContent
    {
        TBufferPtr Buffer;
        ui64 CacheVersion = 0;
        const NBlockCodecs::ICodec* CompressedWith = nullptr;
    };

    TString Cookie;
    using TContentIndex = TMap<ui64, TContent>;
    TContentIndex Content;
    ui64 UpdateVersion = 0;
    // Size of uncompressed Content after serialization to storage
    ui64 UncompressedSize = 0;
    // Size of Content adjusted for in-memory compression
    ui64 CompressedSize = 0;
    // Key of the chunk served by the last UpdateContent or ReadContent.
    std::optional<ui64> LastReadKey;
    // Pointer to the next chunk to be compressed. The compression is
    // only performed if it points to an element older than LastReadKey.
    TContentIndex::iterator CompressionCursor;

    // Null while the handle is not accounted in the module stats.
    TDirectoryHandleModuleStatsPtr Stats;
    ui64 ChunkSwitchStatsMinHandleSize = 0;

    mutable TMutex Lock;

public:
    const fuse_ino_t Index;

public:
    explicit TDirectoryHandle(fuse_ino_t ino);
    ~TDirectoryHandle();

    // Starts accounting the handle in the module stats.
    void AttachStats(
        TDirectoryHandleModuleStatsPtr stats,
        ui64 chunkSwitchStatsMinHandleSize);
    // Stops accounting the handle; later changes of the handle don't touch
    // the stats. Does nothing if the stats are not attached.
    void DetachStats();

    TDirectoryHandleChunk UpdateContent(
        size_t size,
        size_t offset,
        const TBufferPtr& content,
        ui64 cacheVersion,
        TString cookie);

    TResultOrError<TReadContentResult> ReadContent(size_t size, size_t offset);
    void ResetContent();
    TString GetCookie();

    // Returns the handle's current serialized size and chunk count.
    TDirectoryHandleStats GetStats() const;
    bool IsEmpty() const;

    // not thread safe, use only during restoration from storage, before the
    // stats are attached
    void ConsumeChunk(TDirectoryHandleChunk& chunk, TLog& Log);

    // Compresses the oldest yet uncompressed chunk.
    // \return true if a chunk was compressed.
    bool CompressOldestChunk(const NBlockCodecs::ICodec* codec);

private:
    // Requires Lock.
    ui64 GetChunkCount() const;
};

}   // namespace NCloud::NFileStore::NFuse
