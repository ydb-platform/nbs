#pragma once

#include "codec.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/protos/compression.pb.h>

#include <contrib/ydb/library/actors/util/rope.h>

#include <util/generic/array_ref.h>
#include <util/generic/buffer.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/yassert.h>

#include <optional>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

bool IsWorthStoringCompressed(
    ui64 compressedSize,
    ui64 size,
    ui32 minSavedPercent);

TVector<ui32> SplitIntoChunks(TConstArrayRef<ui32> runSizes, ui32 chunkSize);

struct TCompressedBlob
{
    TString Content;
    NProto::TBlobCompressionInfo Info;
};

// Compresses data chunk by chunk. chunkSize is a multiple of blockSize.
// chunkSizes are the uncompressed chunk sizes: each one is a nonzero multiple
// of blockSize and at most chunkSize, their sum is data.size().
// A chunk which is not worth storing compressed is stored raw.
// Invalid arguments return E_ARGUMENT, codec failures return E_FAIL.
TResultOrError<TCompressedBlob> CompressChunks(
    NProto::ECompressionCodec codec,
    ui32 blockSize,
    ui32 chunkSize,
    ui32 minSavedPercent,
    TStringBuf data,
    TConstArrayRef<ui32> chunkSizes);

////////////////////////////////////////////////////////////////////////////////

// Offsets of the chunks of a compressed blob.
class TBlobChunkLayout
{
private:
    // Codec of the chunks which are not raw.
    const NBlockCodecs::ICodec* Codec = nullptr;
    ui32 ChunkCount = 0;
    ui64 UncompressedSize = 0;
    // Regular chunks: the size of every chunk except the last one. Zero for
    // explicit chunks.
    ui64 RegularChunkSize = 0;
    // Explicit chunks: Offsets[i] is the offset of chunk i in the uncompressed
    // blob, Offsets.back() is the uncompressed blob size. Empty for regular
    // chunks.
    TVector<ui64> Offsets;
    // StoredOffsets[i] is the offset of chunk i in the stored blob,
    // StoredOffsets.back() is the stored blob size.
    TVector<ui64> StoredOffsets;

public:
    static TResultOrError<TBlobChunkLayout> Create(
        const NProto::TBlobCompressionInfo& info,
        ui64 blobSize,
        ui32 blockSize);

    const NBlockCodecs::ICodec* GetCodec() const
    {
        return Codec;
    }

    ui32 GetChunkCount() const
    {
        return ChunkCount;
    }

    ui64 GetUncompressedSize() const
    {
        return UncompressedSize;
    }

    // offset < GetUncompressedSize()
    ui32 GetChunkIndex(ui64 offset) const
    {
        Y_ABORT_UNLESS(offset < UncompressedSize);
        return RegularChunkSize
            ? offset / RegularChunkSize
            : FindExplicitChunk(offset);
    }

    ui64 GetChunkOffset(ui32 chunk) const
    {
        return RegularChunkSize ? chunk * RegularChunkSize : Offsets[chunk];
    }

    ui64 GetChunkLength(ui32 chunk) const
    {
        if (!RegularChunkSize) {
            return Offsets[chunk + 1] - Offsets[chunk];
        }
        return chunk + 1 == ChunkCount
            ? UncompressedSize - chunk * RegularChunkSize
            : RegularChunkSize;
    }

    ui64 GetSpanLength(ui32 firstChunk, ui32 lastChunk) const
    {
        return GetChunkOffset(lastChunk) + GetChunkLength(lastChunk)
            - GetChunkOffset(firstChunk);
    }

    ui64 GetStoredChunkOffset(ui32 chunk) const
    {
        return StoredOffsets[chunk];
    }

    ui64 GetStoredChunkLength(ui32 chunk) const
    {
        return StoredOffsets[chunk + 1] - StoredOffsets[chunk];
    }

    ui64 GetStoredSpanLength(ui32 firstChunk, ui32 lastChunk) const
    {
        return StoredOffsets[lastChunk + 1] - StoredOffsets[firstChunk];
    }

    // A compressed chunk is smaller than its data.
    bool IsRawChunk(ui32 chunk) const
    {
        return GetStoredChunkLength(chunk) == GetChunkLength(chunk);
    }

private:
    ui32 FindExplicitChunk(ui64 offset) const;
};

// Returns the chunk which holds the uncompressed offset. previousChunk is the
// chunk of the previous offset: it is checked first.
inline ui32 FindChunk(
    const TBlobChunkLayout& layout,
    std::optional<ui32> previousChunk,
    ui64 offset)
{
    if (previousChunk) {
        const ui64 begin = layout.GetChunkOffset(*previousChunk);
        const ui64 end = begin + layout.GetChunkLength(*previousChunk);
        if (begin <= offset && offset < end) {
            return *previousChunk;
        }
    }
    return layout.GetChunkIndex(offset);
}

////////////////////////////////////////////////////////////////////////////////

// out.size() is layout.GetChunkLength(chunk).
NProto::TError DecompressChunk(
    const TBlobChunkLayout& layout,
    ui32 chunk,
    TStringBuf stored,
    TArrayRef<char> out);

// out.size() is layout.GetSpanLength(firstChunk, lastChunk).
NProto::TError DecompressChunks(
    const TBlobChunkLayout& layout,
    TStringBuf stored,
    ui32 firstChunk,
    ui32 lastChunk,
    TArrayRef<char> out);

// Returns the next size bytes of iter, copying them into buffer only if they
// span rope segments. iter has at least size bytes left.
TStringBuf ExtractContiguous(
    TRope::TConstIterator& iter,
    size_t size,
    TBuffer& buffer);

// Reads the stored chunks which follow one another in the rope. The layout
// and the rope outlive the reader.
class TStoredChunkReader
{
private:
    const TBlobChunkLayout& Layout;
    TRope::TConstIterator Iter;
    size_t RemainingBytes;
    TBuffer Stored;
    TBuffer Decoded;

public:
    TStoredChunkReader(const TBlobChunkLayout& layout, const TRope& data);

    size_t GetRemainingBytes() const
    {
        return RemainingBytes;
    }

    // Returns the uncompressed data of the chunk whose stored bytes are next
    // in the rope. The data is valid until the next call.
    TResultOrError<TStringBuf> ReadChunk(ui32 chunk);
};

////////////////////////////////////////////////////////////////////////////////

ui64 EstimateCompressedSize(
    const NBlockCodecs::ICodec& codec,
    TStringBuf data,
    ui64 chunkSize);

}   // namespace NCloud
