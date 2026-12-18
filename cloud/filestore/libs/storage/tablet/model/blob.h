#pragma once

#include "public.h"

#include "block.h"

#include <cloud/storage/core/libs/tablet/model/commit.h>
#include <cloud/storage/core/libs/tablet/model/partial_blob_id.h>
#include <cloud/storage/core/protos/compression.pb.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TMixedBlobStats
{
    ui32 GarbageBlocksCount = 0;
    ui32 CheckpointBlocksCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TMixedBlobMeta
{
    TPartialBlobId BlobId;
    TVector<TBlock> Blocks;
    std::unique_ptr<NCloud::NProto::TBlobCompressionInfo> CompressionInfo;

    TMixedBlobMeta() = default;

    TMixedBlobMeta(
            const TPartialBlobId& blobId,
            TVector<TBlock> blocks,
            std::unique_ptr<NCloud::NProto::TBlobCompressionInfo>
                compressionInfo)
        : BlobId(blobId)
        , Blocks(std::move(blocks))
        , CompressionInfo(std::move(compressionInfo))
    {}
};

inline std::unique_ptr<NCloud::NProto::TBlobCompressionInfo>
CloneCompressionInfo(
    const NCloud::NProto::TBlobCompressionInfo* compressionInfo)
{
    if (!compressionInfo) {
        return nullptr;
    }
    return std::make_unique<NCloud::NProto::TBlobCompressionInfo>(
        *compressionInfo);
}

using TBlobCompressionInfoMap = THashMap<
    TPartialBlobId,
    NCloud::NProto::TBlobCompressionInfo,
    TPartialBlobIdHash>;

////////////////////////////////////////////////////////////////////////////////

struct TMixedBlob: TMixedBlobMeta
{
    TVector<TBlockDataHolder> Content;

    TMixedBlob() = default;

    TMixedBlob(
            const TPartialBlobId& blobId,
            TVector<TBlock> blocks,
            TVector<TBlockDataHolder> content)
        : TMixedBlobMeta(
            blobId,
            std::move(blocks),
            nullptr /* compressionInfo */)
        , Content(std::move(content))
    {
        Y_DEBUG_ABORT_UNLESS(Blocks.size() == Content.size());
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TMergedBlobMeta
{
    TPartialBlobId BlobId;
    TBlock Block;
    ui32 BlocksCount = 0;

    TMergedBlobMeta() = default;

    TMergedBlobMeta(
            const TPartialBlobId& blobId,
            const TBlock& block,
            ui32 blocksCount)
        : BlobId(blobId)
        , Block(block)
        , BlocksCount(blocksCount)
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TMergedBlob: TMergedBlobMeta
{
    TString BlobContent;

    TMergedBlob() = default;

    TMergedBlob(
            const TPartialBlobId& blobId,
            const TBlock& block,
            ui32 blocksCount,
            TString blobContent)
        : TMergedBlobMeta(blobId, block, blocksCount)
        , BlobContent(std::move(blobContent))
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TCompactionBlob
{
    TPartialBlobId BlobId;
    TVector<TBlockDataRef> Blocks;
    std::unique_ptr<NCloud::NProto::TBlobCompressionInfo> CompressionInfo;

    TCompactionBlob() = default;

    TCompactionBlob(
            const TPartialBlobId& blobId,
            TVector<TBlockDataRef> blocks)
        : BlobId(blobId)
        , Blocks(std::move(blocks))
    {}
};

////////////////////////////////////////////////////////////////////////////////

struct TFlushBytesBlob
{
    TPartialBlobId BlobId;
    TVector<TBlockWithBytes> Blocks;

    TFlushBytesBlob() = default;

    TFlushBytesBlob(
            const TPartialBlobId& blobId,
            TVector<TBlockWithBytes> blocks)
        : BlobId(blobId)
        , Blocks(std::move(blocks))
    {}
};

}   // namespace NCloud::NFileStore::NStorage
