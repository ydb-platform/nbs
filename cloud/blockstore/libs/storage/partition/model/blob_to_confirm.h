#pragma once

#include "public.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/storage/partition_common/model/blob_compression_metadata.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage::NPartition {

////////////////////////////////////////////////////////////////////////////////

struct TBlobToConfirm
{
    ui64 UniqueId;
    TBlockRange32 BlockRange;
    TVector<ui32> Checksums;
    TBlobCompressionMetadata CompressionMetadata;

    TBlobToConfirm(
        ui64 uniqueId,
        const TBlockRange32& blockRange,
        const TVector<ui32>& checksums,
        TBlobCompressionMetadata compressionMetadata)
        : UniqueId(uniqueId)
        , BlockRange(blockRange)
        , Checksums(checksums)
        , CompressionMetadata(std::move(compressionMetadata))
    {}
};

using TCommitIdToBlobsToConfirm = THashMap<ui64, TVector<TBlobToConfirm>>;

bool Overlaps(
    const TCommitIdToBlobsToConfirm& blobs,
    ui64 lowCommitId,
    ui64 highCommitId,
    const TBlockRange32& blockRange);

}   // namespace NCloud::NBlockStore::NStorage::NPartition
