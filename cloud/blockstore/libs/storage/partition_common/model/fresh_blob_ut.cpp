#include "fresh_blob_test.h"

#include <library/cpp/resource/resource.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFreshBlob)
{
    Y_UNIT_TEST(ShouldRestoreFreshBlocks)
    {
        constexpr ui64 commitId = 1234;
        constexpr bool isStoredInDb = false;
        const auto writeTimestamp = TInstant::MicroSeconds(1234567);

        for (const ui32 blockSize: { 4096, 4096 * 4, 4096 * 16 }) {
            const auto buffers = GetBuffers(blockSize);
            const auto blockRanges = GetBlockRanges();
            const auto blockIndices = GetBlockIndices(blockRanges);
            const auto holders = GetHolders(buffers);

            const auto blobContent = BuildWriteFreshBlocksBlobContent(
                blockRanges,
                holders,
                writeTimestamp);

            TVector<TOwningFreshBlock> result;
            TInstant timestamp;
            auto error = ParseFreshBlobContent(
                commitId,
                {},   // BlobId
                blockSize,
                blobContent,
                result,
                timestamp);

            UNIT_ASSERT(SUCCEEDED(error.GetCode()));
            UNIT_ASSERT_VALUES_EQUAL(writeTimestamp, timestamp);
            UNIT_ASSERT_VALUES_EQUAL(15, result.size());

            auto subBuffer = buffers.begin();
            auto buffer = subBuffer->begin();
            auto blockIndex = blockIndices.begin();

            for (ui32 i = 0; i < result.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(*buffer, result[i].Content);

                const auto& block = result[i].Meta;
                UNIT_ASSERT_VALUES_EQUAL(*blockIndex, block.BlockIndex);
                UNIT_ASSERT_VALUES_EQUAL(commitId, block.CommitId);

                UNIT_ASSERT_VALUES_EQUAL(isStoredInDb, block.IsStoredInDb);

                if (++buffer == subBuffer->end()) {
                    if (++subBuffer != buffers.end()) {
                        buffer = subBuffer->begin();
                    }
                }

                ++blockIndex;
            }
        }
    }

    Y_UNIT_TEST(ShouldRestoreZeroedFreshBlocks)
    {
        constexpr ui64 commitId = 1234;
        constexpr bool isStoredInDb = false;
        constexpr ui32 blockSize = 4;
        const auto writeTimestamp = TInstant::MicroSeconds(1234567);

        const TString blobContent = BuildZeroFreshBlocksBlobContent(
            {ZeroFreshBlocksRange},
            writeTimestamp);

        TVector<TOwningFreshBlock> result;
        TInstant timestamp;
        auto error = ParseFreshBlobContent(
            commitId,
            {},   // BlobId
            blockSize,
            blobContent,
            result,
            timestamp);

        UNIT_ASSERT(SUCCEEDED(error.GetCode()));
        UNIT_ASSERT_VALUES_EQUAL(writeTimestamp, timestamp);
        UNIT_ASSERT_VALUES_EQUAL(5, result.size());

        for (ui32 i = 0; i < result.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(TString{}, result[i].Content);

            const auto& block = result[i].Meta;
            UNIT_ASSERT_VALUES_EQUAL(i, block.BlockIndex);
            UNIT_ASSERT_VALUES_EQUAL(commitId, block.CommitId);
            UNIT_ASSERT_VALUES_EQUAL(isStoredInDb, block.IsStoredInDb);
        }
    }

    Y_UNIT_TEST(ShouldEstimateSerializedZeroBlobSize)
    {
        for (const auto timestamp:
             {TInstant::Zero(),
              TInstant::MicroSeconds(1234567),
              TInstant::Max()})
        {
            TZeroFreshBlocksBlobSizeEstimator estimator;
            TVector<TBlockRange32> ranges;
            auto checkSize = [&]
            {
                UNIT_ASSERT_VALUES_EQUAL(
                    BuildZeroFreshBlocksBlobContent(ranges, timestamp).size(),
                    estimator.GetSize(timestamp));
            };
            checkSize();

            // Exercise block-index varints and packed-array length prefixes.
            for (const ui32 index:
                 {0u, 127u, 128u, 16383u, 16384u, 1u << 28, Max<ui32>()})
            {
                const auto range = TBlockRange32::MakeOneBlock(index);
                ranges.push_back(range);
                estimator.AddBlockRange(range);
                checkSize();
            }
            for (const size_t count: {25u, 26u, 127u, 128u, 3276u, 3277u}) {
                while (ranges.size() < count) {
                    const auto range =
                        TBlockRange32::MakeClosedInterval(0, Max<ui32>());
                    ranges.push_back(range);
                    estimator.AddBlockRange(range);
                }
                checkSize();
            }
            ranges.clear();
            estimator = {};
            checkSize();
        }
    }

    Y_UNIT_TEST(ShouldFailToParseTruncatedFreshBlob)
    {
        constexpr ui32 blockSize = 4;

        // A zero blob has no block data, so its content is the header
        // followed by the meta protobuf.
        const TString blobContent = BuildZeroFreshBlocksBlobContent(
            {ZeroFreshBlocksRange},
            TInstant::MicroSeconds(1234567));

        for (const size_t size: {0UL, 3UL, blobContent.size() - 1}) {
            TVector<TOwningFreshBlock> result;
            TInstant timestamp;
            const auto error = ParseFreshBlobContent(
                1234,   // commitId
                {},     // BlobId
                blockSize,
                blobContent.substr(0, size),
                result,
                timestamp);

            UNIT_ASSERT_VALUES_EQUAL_C(E_FAIL, error.GetCode(), size);
            UNIT_ASSERT_VALUES_EQUAL_C(0, result.size(), size);
        }
    }

    Y_UNIT_TEST(SerializationShouldBeForwardAndBackwardCompatibleWrite)
    {
        constexpr ui64 commitId = 1234;
        constexpr ui32 blockSize = 4096;
        constexpr bool isStoredInDb = false;

        const auto buffers = GetBuffers(blockSize);
        const auto blockRanges = GetBlockRanges();
        const auto blockIndices = GetBlockIndices(blockRanges);
        const auto holders = GetHolders(buffers);

        auto oldBlobContent = NResource::Find("fresh_write.blob");

        TVector<TOwningFreshBlock> result;
        TInstant timestamp = TInstant::Max();
        auto error = ParseFreshBlobContent(
            commitId,
            {},   // BlobId
            blockSize,
            oldBlobContent,
            result,
            timestamp);

        UNIT_ASSERT(SUCCEEDED(error.GetCode()));
        // Old blobs have no timestamp.
        UNIT_ASSERT_VALUES_EQUAL(TInstant::Zero(), timestamp);
        UNIT_ASSERT_VALUES_EQUAL(15, result.size());

        auto subBuffer = buffers.begin();
        auto buffer = subBuffer->begin();
        auto blockIndex = blockIndices.begin();

        for (ui32 i = 0; i < result.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(*buffer, result[i].Content);

            const auto& block = result[i].Meta;
            UNIT_ASSERT_VALUES_EQUAL(*blockIndex, block.BlockIndex);
            UNIT_ASSERT_VALUES_EQUAL(commitId, block.CommitId);

            UNIT_ASSERT_VALUES_EQUAL(isStoredInDb, block.IsStoredInDb);

            if (++buffer == subBuffer->end()) {
                if (++subBuffer != buffers.end()) {
                    buffer = subBuffer->begin();
                }
            }

            ++blockIndex;
        }

        auto newBlobContent = BuildWriteFreshBlocksBlobContent(
            blockRanges,
            holders,
            TInstant::Zero());

        UNIT_ASSERT_VALUES_EQUAL(oldBlobContent.size(), newBlobContent.size());
        for (size_t i = 0; i < oldBlobContent.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(oldBlobContent[i], newBlobContent[i]);
        }
    }

    Y_UNIT_TEST(SerializationShouldBeForwardAndBackwardCompatibleZero)
    {
        constexpr ui64 commitId = 1234;
        constexpr bool isStoredInDb = false;
        constexpr ui32 blockSize = 4;

        auto oldBlobContent = NResource::Find("fresh_zero.blob");

        TVector<TOwningFreshBlock> result;
        TInstant timestamp = TInstant::Max();
        auto error = ParseFreshBlobContent(
            commitId,
            {},   // BlobId
            blockSize,
            oldBlobContent,
            result,
            timestamp);

        UNIT_ASSERT(SUCCEEDED(error.GetCode()));
        // Old blobs have no timestamp.
        UNIT_ASSERT_VALUES_EQUAL(TInstant::Zero(), timestamp);
        UNIT_ASSERT_VALUES_EQUAL(5, result.size());

        for (ui32 i = 0; i < result.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(TString{}, result[i].Content);

            const auto& block = result[i].Meta;
            UNIT_ASSERT_VALUES_EQUAL(i, block.BlockIndex);
            UNIT_ASSERT_VALUES_EQUAL(commitId, block.CommitId);
            UNIT_ASSERT_VALUES_EQUAL(isStoredInDb, block.IsStoredInDb);
        }

        auto newBlobContent = BuildZeroFreshBlocksBlobContent(
            {ZeroFreshBlocksRange},
            TInstant::Zero());

        UNIT_ASSERT_VALUES_EQUAL(oldBlobContent.size(), newBlobContent.size());
        for (size_t i = 0; i < oldBlobContent.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(oldBlobContent[i], newBlobContent[i]);
        }
    }
}

}   // namespace NCloud::NBlockStore::NStorage
