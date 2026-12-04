#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/compression/blob_compression.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/library/actors/util/rope.h>

#include <util/generic/ptr.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// The bytes to read from BlobStorage for ranges of compressed blob.
struct TCompressedBlobReadPlan
{
    TBlobChunkLayout Layout;
    // one span per TEvGet query
    TVector<TChunkSpan> Spans;
};

/**
 * @param ranges - Nonempty ranges of the uncompressed blob in ascending order
 *  without overlap.
 *
 * @return - E_ARGUMENT for an invalid compression info or range.
 */
template <TBlobRanges TRanges>
TResultOrError<TCompressedBlobReadPlan> PlanCompressedBlobRead(
    const NCloud::NProto::TBlobCompressionInfo& compressionInfo,
    ui32 blobSize,
    ui32 blockSize,
    TRanges&& ranges)
{
    auto layout =
        TBlobChunkLayout::Create(compressionInfo, blobSize, blockSize);
    if (HasError(layout)) {
        return layout.GetError();
    }

    TCompressedBlobReadPlan plan;
    plan.Layout = layout.ExtractResult();

    auto spans = FindChunkSpans(plan.Layout, ranges);
    if (HasError(spans)) {
        return spans.GetError();
    }
    plan.Spans = spans.ExtractResult();

    return plan;
}

struct TGetQueries
{
    TArrayHolder<NKikimr::TEvBlobStorage::TEvGet::TQuery> Items;
    size_t Size = 0;
};

// Returns one query per span.
TGetQueries MakeGetQueries(
    const TCompressedBlobReadPlan& plan,
    const NKikimr::TLogoBlobID& blobId);

// Checks the response of GetQueries and returns the stored
// bytes of the spans, one span after another.
TResultOrError<TRope> ExtractStoredSpans(
    const TCompressedBlobReadPlan& plan,
    const NKikimr::TLogoBlobID& blobId,
    const NKikimr::TEvBlobStorage::TEvGetResult& response);

}   // namespace NCloud::NFileStore::NStorage
