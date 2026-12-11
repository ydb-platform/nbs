#include "compressed_blob_read.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

namespace NCloud::NFileStore::NStorage {

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 ChunkSize = 16_KB;

// chunk 1 is raw
constexpr ui32 StoredChunkSizes[] = {1000, ChunkSize, 2000, 500};
constexpr ui32 StoredBlobSize = 1000 + ChunkSize + 2000 + 500;

const TLogoBlobID BlobId(1, 1, 1, 0, StoredBlobSize, 0);

NCloud::NProto::TBlobCompressionInfo MakeCompressionInfo()
{
    NCloud::NProto::TBlobCompressionInfo info;
    info.SetCodec(NCloud::NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE);
    for (const ui32 size: StoredChunkSizes) {
        info.AddCompressedChunkSizes(size == ChunkSize ? 0 : size);
    }
    auto* chunks = info.MutableRegularChunks();
    chunks->SetMaxUncompressedChunkSize(ChunkSize);
    chunks->SetLastUncompressedChunkSize(ChunkSize);
    return info;
}

// chunks 0 and 1 make one span, chunk 3 makes another one
TCompressedBlobReadPlan PlanRead()
{
    const TVector<TBlobRange> ranges = {
        {0, 4_KB},
        {20_KB, 4_KB},
        {60_KB, 4_KB},
    };

    auto plan = PlanCompressedBlobRead(
        MakeCompressionInfo(),
        StoredBlobSize,
        DefaultBlockSize,
        ranges);
    UNIT_ASSERT_C(!HasError(plan), FormatError(plan.GetError()));
    return plan.ExtractResult();
}

struct TPart
{
    NKikimrProto::EReplyStatus Status;
    TLogoBlobID Id;
    TString Data;
};

std::unique_ptr<TEvBlobStorage::TEvGetResult> MakeResponse(
    const TVector<TPart>& parts)
{
    auto response = std::make_unique<TEvBlobStorage::TEvGetResult>(
        NKikimrProto::OK,
        parts.size(),
        0 /* groupId */);
    for (size_t i = 0; i < parts.size(); ++i) {
        response->Responses[i].Status = parts[i].Status;
        response->Responses[i].Id = parts[i].Id;
        response->Responses[i].Buffer = TRope(parts[i].Data);
    }
    return response;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCompressedBlobReadTest)
{
    Y_UNIT_TEST(ShouldPlanReadAndMakeQueries)
    {
        const auto plan = PlanRead();

        UNIT_ASSERT_VALUES_EQUAL(3, plan.Ranges.size());
        UNIT_ASSERT_VALUES_EQUAL(2, plan.Spans.size());
        UNIT_ASSERT_VALUES_EQUAL(0, plan.Spans[0].FirstChunk);
        UNIT_ASSERT_VALUES_EQUAL(1, plan.Spans[0].LastChunk);
        UNIT_ASSERT_VALUES_EQUAL(3, plan.Spans[1].FirstChunk);
        UNIT_ASSERT_VALUES_EQUAL(3, plan.Spans[1].LastChunk);

        const auto queries = MakeGetQueries(plan, BlobId);
        UNIT_ASSERT_VALUES_EQUAL(2, queries.Size);

        UNIT_ASSERT_VALUES_EQUAL(BlobId, queries.Items[0].Id);
        UNIT_ASSERT_VALUES_EQUAL(0, queries.Items[0].Shift);
        UNIT_ASSERT_VALUES_EQUAL(1000 + ChunkSize, queries.Items[0].Size);

        UNIT_ASSERT_VALUES_EQUAL(BlobId, queries.Items[1].Id);
        UNIT_ASSERT_VALUES_EQUAL(1000 + ChunkSize + 2000, queries.Items[1].Shift);
        UNIT_ASSERT_VALUES_EQUAL(500, queries.Items[1].Size);
    }

    Y_UNIT_TEST(ShouldFailToPlanReadForInvalidCompressionInfo)
    {
        auto info = MakeCompressionInfo();
        info.MutableCompressedChunkSizes()->RemoveLast();

        const TVector<TBlobRange> ranges = {{0, 4_KB}};
        const auto plan = PlanCompressedBlobRead(
            info,
            StoredBlobSize,
            DefaultBlockSize,
            ranges);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_ARGUMENT,
            plan.GetError().GetCode(),
            FormatError(plan.GetError()));
    }

    Y_UNIT_TEST(ShouldExtractStoredSpans)
    {
        const auto plan = PlanRead();

        const TString first(1000 + ChunkSize, 'a');
        const TString second(500, 'b');
        const auto response = MakeResponse({
            {NKikimrProto::OK, BlobId, first},
            {NKikimrProto::OK, BlobId, second},
        });

        const auto data = ExtractStoredSpans(plan, BlobId, *response);
        UNIT_ASSERT_C(!HasError(data), FormatError(data.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            first + second,
            data.GetResult().ConvertToString());
    }

    Y_UNIT_TEST(ShouldRejectResponseWhichDoesNotMatchQueries)
    {
        const auto plan = PlanRead();

        const TString first(1000 + ChunkSize, 'a');
        const TString second(500, 'b');
        const TLogoBlobID otherBlobId(1, 1, 2, 0, StoredBlobSize, 0);

        const TVector<TVector<TPart>> responses = {
            // a part is missing
            {{NKikimrProto::OK, BlobId, first}},
            // a part is not read
            {
                {NKikimrProto::OK, BlobId, first},
                {NKikimrProto::NODATA, BlobId, {}},
            },
            // a part of another blob
            {
                {NKikimrProto::OK, BlobId, first},
                {NKikimrProto::OK, otherBlobId, second},
            },
            // a part of a wrong size
            {
                {NKikimrProto::OK, BlobId, first},
                {NKikimrProto::OK, BlobId, second + "b"},
            },
        };

        for (size_t i = 0; i < responses.size(); ++i) {
            const auto response = MakeResponse(responses[i]);
            const auto data = ExtractStoredSpans(plan, BlobId, *response);
            UNIT_ASSERT_C(HasError(data), i);
        }
    }
}

}   // namespace NCloud::NFileStore::NStorage
