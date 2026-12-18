#include "compressed_blob_write.h"

#include "config.h"

#include <cloud/storage/core/libs/compression/codec.h>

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

}   // namespace NCloud::NFileStore::NStorage
