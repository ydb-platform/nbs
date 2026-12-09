#include "compaction_compressor.h"

#include <cloud/filestore/libs/storage/core/public.h>

#include <cloud/storage/core/libs/compression/blob_compression.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

TCompactionCompressor::TCompactionCompressor(TTestEnv& env)
{
    using TWriteBlob = TEvIndexTabletPrivate::TEvWriteBlobRequest;
    using TAddBlob = TEvIndexTabletPrivate::TEvAddBlobRequest;

    auto& runtime = env.GetRuntime();

    WriteBlobObserver = runtime.AddObserver<TWriteBlob>(
        [this] (TWriteBlob::TPtr& ev) {
            OnWriteBlob(*ev->Get());
        });

    AddBlobObserver = runtime.AddObserver<TAddBlob>(
        [this] (TAddBlob::TPtr& ev) {
            OnAddBlob(*ev->Get());
        });
}

void TCompactionCompressor::OnWriteBlob(
    TEvIndexTabletPrivate::TEvWriteBlobRequest& msg)
{
    using EMode = TEvIndexTabletPrivate::EWriteBlobMode;
    if (!Enabled || msg.Mode != EMode::Compaction) {
        return;
    }

    for (auto& blob: msg.Blobs) {
        const TVector<ui32> runs = {static_cast<ui32>(blob.BlobContent.size())};
        auto compressed = CompressChunks(
            NCloud::NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE,
            DefaultBlockSize,
            ChunkSize,
            12,   // minSavedPercent
            blob.BlobContent,
            SplitIntoChunks(runs, ChunkSize));
        Y_ABORT_UNLESS(!HasError(compressed));

        auto [content, info] = compressed.ExtractResult();
        if (Spoil) {
            Spoil(content, info);
        }

        const TPartialBlobId blobId(
            blob.BlobId.Generation(),
            blob.BlobId.Step(),
            blob.BlobId.Channel(),
            content.size(),
            blob.BlobId.Cookie(),
            blob.BlobId.PartId());

        Blobs[blob.BlobId] = {blobId, std::move(info)};
        blob.BlobId = blobId;
        blob.BlobContent = std::move(content);
    }
}

void TCompactionCompressor::OnAddBlob(
    TEvIndexTabletPrivate::TEvAddBlobRequest& msg)
{
    if (msg.Mode != EAddBlobMode::Compaction) {
        return;
    }

    for (auto& blob: msg.MixedBlobs) {
        if (const auto* compressed = Blobs.FindPtr(blob.BlobId)) {
            blob.CompressionInfo =
                std::make_unique<NCloud::NProto::TBlobCompressionInfo>(
                    compressed->Info);
            blob.BlobId = compressed->BlobId;
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
