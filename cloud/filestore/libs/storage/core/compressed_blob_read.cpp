#include "compressed_blob_read.h"

namespace NCloud::NFileStore::NStorage {

using namespace NKikimr;

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TCompressedBlobReadPlan> PlanCompressedBlobRead(
    const NCloud::NProto::TBlobCompressionInfo& compressionInfo,
    ui32 blobSize,
    ui32 blockSize,
    TVector<TBlobRange> ranges)
{
    auto layout =
        TBlobChunkLayout::Create(compressionInfo, blobSize, blockSize);
    if (HasError(layout)) {
        return layout.GetError();
    }

    TCompressedBlobReadPlan plan;
    plan.Layout = layout.ExtractResult();
    plan.Ranges = std::move(ranges);

    auto spans = FindChunkSpans(plan.Layout, plan.Ranges);
    if (HasError(spans)) {
        return spans.GetError();
    }
    plan.Spans = spans.ExtractResult();

    return plan;
}

TGetQueries MakeGetQueries(
    const TCompressedBlobReadPlan& plan,
    const TLogoBlobID& blobId)
{
    using TQuery = TEvBlobStorage::TEvGet::TQuery;

    const auto& layout = plan.Layout;

    TGetQueries queries;
    queries.Size = plan.Spans.size();
    queries.Items.Reset(new TQuery[queries.Size]);
    for (size_t i = 0; i < queries.Size; ++i) {
        const auto& span = plan.Spans[i];
        queries.Items[i].Set(
            blobId,
            layout.GetStoredChunkOffset(span.FirstChunk),
            layout.GetStoredSpanLength(span.FirstChunk, span.LastChunk));
    }

    return queries;
}

TResultOrError<TRope> ExtractStoredSpans(
    const TCompressedBlobReadPlan& plan,
    const TLogoBlobID& blobId,
    const TEvBlobStorage::TEvGetResult& response)
{
    if (response.ResponseSz != plan.Spans.size()) {
        return MakeError(E_FAIL, "invalid response received");
    }

    TRope data;

    for (size_t i = 0; i < response.ResponseSz; ++i) {
        const auto& part = response.Responses[i];
        const auto& span = plan.Spans[i];

        if (part.Status != NKikimrProto::OK) {
            return MakeError(MAKE_KIKIMR_ERROR(part.Status), "read error");
        }

        const ui64 storedSize =
            plan.Layout.GetStoredSpanLength(span.FirstChunk, span.LastChunk);
        if (part.Id != blobId || part.Buffer.size() != storedSize) {
            return MakeError(E_FAIL, "invalid response received");
        }

        data.Insert(data.End(), TRope(part.Buffer));
    }

    return data;
}

}   // namespace NCloud::NFileStore::NStorage
