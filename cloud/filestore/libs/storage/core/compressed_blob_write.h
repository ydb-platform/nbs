#pragma once

#include "public.h"

#include <cloud/storage/core/libs/compression/blob_compression.h>

#include <util/generic/strbuf.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TBlobCompressionConfig> MakeBlobCompressionConfig(
    const TStorageConfig& config,
    ui32 blockSize);

////////////////////////////////////////////////////////////////////////////////

struct TBlobCompressionStats
{
    ui64 UncompressedBytes = 0;
    // bytes which are stored for UncompressedBytes, or would be stored if the
    // compression is only measured
    ui64 CompressedBytesWritten = 0;
    // the same if every chunk which shrinks was stored compressed
    ui64 CompressedBytesCalculated = 0;
    ui64 ZeroBytes = 0;
};

}   // namespace NCloud::NFileStore::NStorage
