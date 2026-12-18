#include "fs_directory_handle.h"

#include <util/string/builder.h>

namespace NCloud::NFileStore::NFuse {

namespace {

////////////////////////////////////////////////////////////////////////////////

// Fixed-size serialization overhead for TDirectoryHandleChunk
constexpr size_t BaseSerializedSize = sizeof(ui64) +   // Index
                                      sizeof(ui64) +   // UpdateVersion
                                      sizeof(ui32);    // Cookie length

}   // namespace

////////////////////////////////////////////////////////////////////////////////

size_t TDirectoryHandleChunk::GetSerializedSize() const
{
    size_t size = BaseSerializedSize + Cookie.size();
    if (Key) {
        size += sizeof(ui64) + sizeof(ui32);   // Key value and content size
        if (DirectoryContent.Content) {
            size += DirectoryContent.Content->Size();
        }
    }
    return size;
}

void TDirectoryHandleChunk::Serialize(TBufferOutput& output) const
{
    output.Write(&Index, sizeof(Index));
    output.Write(&UpdateVersion, sizeof(UpdateVersion));

    ui32 cookieLen = Cookie.size();
    output.Write(&cookieLen, sizeof(cookieLen));
    if (cookieLen > 0) {
        output.Write(Cookie.data(), cookieLen);
    }

    if (!Key) {
        return;
    }

    ui64 keyValue = Key.value();

    output.Write(&keyValue, sizeof(keyValue));
    ui32 bufferSize = DirectoryContent.Content != nullptr
                          ? DirectoryContent.Content->Size()
                          : 0;
    output.Write(&bufferSize, sizeof(bufferSize));
    if (bufferSize > 0) {
        output.Write(DirectoryContent.Content->Data(), bufferSize);
    }
}

std::optional<TDirectoryHandleChunk> TDirectoryHandleChunk::Deserialize(
    TMemoryInput& input)
{
    if (input.Avail() < sizeof(fuse_ino_t)) {
        return std::nullopt;
    }

    TDirectoryHandleChunk chunk;

    if (input.Load(&chunk.Index, sizeof(chunk.Index)) != sizeof(chunk.Index)) {
        return std::nullopt;
    }

    if (input.Load(&chunk.UpdateVersion, sizeof(chunk.UpdateVersion)) !=
        sizeof(chunk.UpdateVersion))
    {
        return std::nullopt;
    }

    ui32 cookieLen = 0;
    if (input.Load(&cookieLen, sizeof(cookieLen)) != sizeof(cookieLen)) {
        return std::nullopt;
    }

    if (cookieLen > 0) {
        if (input.Avail() < cookieLen) {
            return std::nullopt;
        }
        chunk.Cookie.resize(cookieLen);
        if (input.Load(chunk.Cookie.begin(), cookieLen) != cookieLen) {
            return std::nullopt;
        }
    }

    if (input.Avail() > 0) {
        ui64 key = 0;
        if (input.Load(&key, sizeof(key)) != sizeof(key)) {
            return std::nullopt;
        }
        chunk.Key = key;

        ui32 bufferSize = 0;
        if (input.Load(&bufferSize, sizeof(bufferSize)) != sizeof(bufferSize)) {
            return std::nullopt;
        }

        if (bufferSize > 0) {
            if (input.Avail() < bufferSize) {
                return std::nullopt;
            }
            chunk.DirectoryContent.Content = std::make_shared<TBuffer>();
            chunk.DirectoryContent.Content->Resize(bufferSize);
            if (input.Load(
                    chunk.DirectoryContent.Content->Data(),
                    bufferSize) != bufferSize)
            {
                return std::nullopt;
            }
        }
    }

    return chunk;
}

////////////////////////////////////////////////////////////////////////////////

TDirectoryHandle::TDirectoryHandle(fuse_ino_t ino)
    : UncompressedSize(BaseSerializedSize)
    , CompressedSize(BaseSerializedSize)
    , CompressionCursor(Content.end())
    , Index(ino)
{}

TDirectoryHandle::~TDirectoryHandle()
{
    DetachStats();
}

void TDirectoryHandle::AttachStats(
    TDirectoryHandleModuleStatsPtr stats,
    ui64 chunkSwitchStatsMinHandleSize)
{
    Y_ABORT_UNLESS(stats);

    with_lock (Lock) {
        Y_ABORT_UNLESS(!Stats);
        Stats = std::move(stats);
        ChunkSwitchStatsMinHandleSize = chunkSwitchStatsMinHandleSize;

        Stats->ChangeCacheSize(static_cast<i64>(CompressedSize));
        Stats->ChangeUncompressedCacheSize(static_cast<i64>(UncompressedSize));
        Stats->ChangeChunkCount(static_cast<i64>(GetChunkCount()));
        Stats->ChangeOpenHandleCount(1);
    }
}

void TDirectoryHandle::DetachStats()
{
    with_lock (Lock) {
        if (!Stats) {
            return;
        }

        Stats->ChangeCacheSize(-static_cast<i64>(CompressedSize));
        Stats->ChangeUncompressedCacheSize(-static_cast<i64>(UncompressedSize));
        Stats->ChangeChunkCount(-static_cast<i64>(GetChunkCount()));
        Stats->ChangeOpenHandleCount(-1);
        Stats.reset();
    }
}

TDirectoryHandleChunk TDirectoryHandle::UpdateContent(
    size_t size,
    size_t offset,
    const TBufferPtr& content,
    ui64 cacheVersion,
    TString cookie)
{
    size_t end = offset + content->size();
    TDirectoryHandleChunk chunk{
        .Index = Index,
        .DirectoryContent = {
            .Content = content,
            .Offset = 0,
            .MaxSize = size,
            .CacheVersion = cacheVersion,
        },
    };
    if (!content->Empty()) {
        chunk.Key = end;
    }

    with_lock (Lock) {
        if (chunk.Key) {
            Y_ABORT_UNLESS(Content.upper_bound(end) == Content.end());
            Content[end] = {.Buffer = content, .CacheVersion = cacheVersion};
            LastReadKey = end;
            if (CompressionCursor == Content.end()) {
                CompressionCursor = Content.find(end);
            }
        }
        Cookie = std::move(cookie);
        chunk.Cookie = Cookie;
        chunk.UpdateVersion = ++UpdateVersion;

        const size_t chunkSize = chunk.GetSerializedSize();
        UncompressedSize += chunkSize;
        CompressedSize += chunkSize;
        if (Stats) {
            Stats->ChangeCacheSize(static_cast<i64>(chunkSize));
            Stats->ChangeUncompressedCacheSize(static_cast<i64>(chunkSize));
            Stats->ChangeChunkCount(1);
        }
    }

    return chunk;
}

TResultOrError<TReadContentResult> TDirectoryHandle::ReadContent(
    size_t size,
    size_t offset)
{
    using EStatus = TReadContentResult::EStatus;

    with_lock (Lock) {
        auto it = Content.upper_bound(offset);
        if (it == Content.end()) {
            if (!Cookie) {
                return TReadContentResult{.Status = EStatus::Eof};
            }
            const ui64 cachedEnd =
                Content.empty() ? 0 : Content.rbegin()->first;
            if (offset != cachedEnd) {
                return MakeError(
                    E_FS_INVAL,
                    TStringBuilder()
                        << "offset " << offset << " is beyond cached content");
            }
            return TReadContentResult{.Status = EStatus::Miss};
        }

        if (it->second.CompressedWith) {
            auto outBuf = std::make_shared<TBuffer>();
            const auto compressedSize = it->second.Buffer->Size();
            it->second.CompressedWith->Decode(*(it->second.Buffer), *outBuf);
            it->second.Buffer = std::move(outBuf);
            it->second.CompressedWith = nullptr;
            const auto uncompressedSize = it->second.Buffer->Size();
            Y_DEBUG_ABORT_UNLESS(uncompressedSize > compressedSize);
            CompressedSize += uncompressedSize - compressedSize;
            if (Stats) {
                Stats->ChangeCacheSize(
                    static_cast<i64>(uncompressedSize - compressedSize));
            }
        }

        const auto& content = it->second.Buffer;
        Y_DEBUG_ABORT_UNLESS(it->first >= content->size());
        const size_t start = it->first - content->size();
        if (offset < start) {
            return MakeError(
                E_FS_INVAL,
                TStringBuilder() << "offset " << offset
                                 << " is before cached chunk " << start);
        }

        // A chunk switch is a read from a different chunk than the last one
        // served. Reads of the newest chunk don't count, nor does the first
        // read after restore, when there is no last chunk.
        const bool chunkSwitched = LastReadKey && *LastReadKey != it->first &&
                                   std::next(it) != Content.end();
        LastReadKey = it->first;
        if (chunkSwitched && Stats &&
            UncompressedSize > ChunkSwitchStatsMinHandleSize)
        {
            Stats->IncrementChunkSwitchCount();
        }

        return TReadContentResult{
            .Status = EStatus::Hit,
            .DirectoryContent = {
                .Content = content,
                .Offset = offset - start,
                .MaxSize = size,
                .CacheVersion = it->second.CacheVersion}};
    }
}

void TDirectoryHandle::ResetContent()
{
    with_lock (Lock) {
        if (Stats) {
            // Only the first chunk is left after the reset.
            Stats->ChangeCacheSize(
                -static_cast<i64>(CompressedSize - BaseSerializedSize));
            Stats->ChangeUncompressedCacheSize(
                -static_cast<i64>(UncompressedSize - BaseSerializedSize));
            Stats->ChangeChunkCount(-static_cast<i64>(UpdateVersion));
            Stats->IncrementRewindCount();
        }

        Content.clear();
        LastReadKey.reset();
        Cookie.clear();
        UpdateVersion = 0;
        UncompressedSize = BaseSerializedSize;
        CompressedSize = BaseSerializedSize;
        CompressionCursor = Content.end();
    }
}

bool TDirectoryHandle::IsEmpty() const
{
    with_lock (Lock) {
        return Content.empty() && Cookie.empty() && UpdateVersion == 0 &&
               UncompressedSize == BaseSerializedSize;
    }
}

TString TDirectoryHandle::GetCookie()
{
    with_lock (Lock) {
        return Cookie;
    }
}

TDirectoryHandleStats TDirectoryHandle::GetStats() const
{
    with_lock (Lock) {
        return {
            .SerializedSize = UncompressedSize,
            .ChunkCount = GetChunkCount(),
        };
    }
}

ui64 TDirectoryHandle::GetChunkCount() const
{
    return UpdateVersion + 1;
}

void TDirectoryHandle::ConsumeChunk(TDirectoryHandleChunk& chunk, TLog& Log)
{
    Y_ABORT_UNLESS(Index == chunk.Index);
    Y_DEBUG_ABORT_UNLESS(!Stats); // Should never be called after initialization

    const size_t chunkSize = chunk.GetSerializedSize();
    size_t serializedSizeDelta = 0;
    // The handle already counts BaseSerializedSize for the first chunk.
    // Add only the extra bytes for the first chunk. Count later chunks in full.
    if (chunk.UpdateVersion == 0) {
        Y_ABORT_UNLESS(
            chunkSize >= BaseSerializedSize,
            "Chunk size %zu is smaller than base serialized size %zu",
            chunkSize,
            BaseSerializedSize);
        serializedSizeDelta = chunkSize - BaseSerializedSize;
    } else {
        serializedSizeDelta = chunkSize;
    }

    // Storage chunks are yet never compressed
    UncompressedSize += serializedSizeDelta;
    CompressedSize += serializedSizeDelta;

    if (chunk.UpdateVersion > UpdateVersion) {
        UpdateVersion = chunk.UpdateVersion;
        Cookie = std::move(chunk.Cookie);
    }

    if (chunk.Key && chunk.DirectoryContent.Content) {
        const auto insertResult = Content.emplace(
            chunk.Key.value(),
            std::move(chunk.DirectoryContent.Content));
        if (!insertResult.second) {
            STORAGE_WARN(
                "directory handle " << Index << " already contains chunk key "
                                    << chunk.Key.value() << ", update version "
                                    << chunk.UpdateVersion);
        } else {
            if (CompressionCursor == Content.end() ||
                CompressionCursor->first > chunk.Key)
            {
                CompressionCursor = insertResult.first;
            }
        }
    }
}

bool TDirectoryHandle::CompressOldestChunk(const NBlockCodecs::ICodec* codec)
{
    with_lock (Lock) {
        if (CompressionCursor == Content.end() || !LastReadKey) {
            return false;
        }

        // Find the next chunk for compression.
        while (CompressionCursor != Content.end() &&
               CompressionCursor->second.CompressedWith)
        {
            ++CompressionCursor;
        }
        if (CompressionCursor == Content.end() ||
            CompressionCursor->first >= LastReadKey)
        {
            return false;
        }

        auto outBuffer = std::make_shared<TBuffer>();
        codec->Encode(*(CompressionCursor->second.Buffer), *outBuffer);
        outBuffer->ShrinkToFit();

        const auto initialSize = CompressionCursor->second.Buffer->Size();
        if (const auto compressedSize = outBuffer->Size();
            compressedSize < initialSize)
        {
            CompressionCursor->second.Buffer = std::move(outBuffer);
            CompressionCursor->second.CompressedWith = codec;
            CompressedSize -= (initialSize - compressedSize);
            if (Stats) {
                Stats->ChangeCacheSize(
                    -static_cast<i64>(initialSize - compressedSize));
            }
        }

        ++CompressionCursor;
    }

    return true;
}

}   // namespace NCloud::NFileStore::NFuse
