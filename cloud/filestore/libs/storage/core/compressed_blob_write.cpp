#include "compressed_blob_write.h"

#include "config.h"

#include <cloud/storage/core/libs/compression/codec.h>

#include <util/generic/algorithm.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TBlobCompressionConfig> MakeBlobCompressionConfig(
    const TStorageConfig& config,
    ui32 blockSize)
{
    const auto codec = ParseCompressionCodec(config.GetBlobCompressionCodec());
    if (HasError(codec.GetError())) {
        return codec.GetError();
    }

    TBlobCompressionConfig result(
        codec.GetResult(),
        blockSize,
        config.GetBlobCompressionChunkSize(),
        config.GetBlobCompressionMinSavedPercent());

    const auto error = NormalizeBlobCompressionConfig(result);
    if (HasError(error)) {
        return error;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError MeasureBlobCompression(
    const TBlobCompressionConfig& config,
    TStringBuf data,
    TBlobCompressionStats& stats)
{
    const auto codec = GetCompressionCodec(config.Codec);
    if (HasError(codec.GetError())) {
        return codec.GetError();
    }

    const ui64 compressedSize =
        EstimateCompressedSize(*codec.GetResult(), data, config.ChunkSize);

    stats.UncompressedBytes += data.size();
    stats.CompressedBytesWritten += compressedSize;
    stats.CompressedBytesCalculated += compressedSize;
    stats.ZeroBytes += Count(data, '\0');

    return {};
}

}   // namespace NCloud::NFileStore::NStorage
