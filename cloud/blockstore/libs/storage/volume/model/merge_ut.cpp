#include "merge.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TMergeTest)
{
    Y_UNIT_TEST(ShouldMergeBlobCompressionMetadata)
    {
        NProto::TDescribeBlocksResponse dst;
        for (ui32 partitionId = 0; partitionId < 3; ++partitionId) {
            NProto::TDescribeBlocksResponse src;
            auto* piece = src.AddBlobPieces();
            piece->MutableBlobId()->SetRawX1(partitionId + 1);
            piece->SetBSGroupId(42 + partitionId);
            if (partitionId == 0) {
                auto* info = piece->MutableCompressedMetadata();
                info->SetCodec(NCloud::NProto::COMPRESSION_CODEC_ZSTD_3);
                info->MutableRegularChunks()->SetMaxUncompressedChunkSize(
                    2 * 4096);
                info->AddCompressedChunkSizes(123);
            } else if (partitionId == 1) {
                piece->MutableNotCompressedMarker();
            }

            auto expected = *piece;
            auto* range = piece->AddRanges();
            range->SetBlobOffset(10);
            range->SetBlockIndex(2);
            range->SetBlocksCount(8);

            // The range crosses three stripes belonging to this partition.
            auto* first = expected.AddRanges();
            first->SetBlobOffset(10);
            first->SetBlockIndex(2 + 4 * partitionId);
            first->SetBlocksCount(2);
            auto* second = expected.AddRanges();
            second->SetBlobOffset(12);
            second->SetBlockIndex(12 + 4 * partitionId);
            second->SetBlocksCount(4);
            auto* third = expected.AddRanges();
            third->SetBlobOffset(16);
            third->SetBlockIndex(24 + 4 * partitionId);
            third->SetBlocksCount(2);

            MergeDescribeBlocksResponse(src, dst, 4, 4096, 3, partitionId);
            UNIT_ASSERT_VALUES_EQUAL(partitionId + 1, dst.BlobPiecesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                expected.SerializeAsString(),
                dst.GetBlobPieces(partitionId).SerializeAsString());
        }
        UNIT_ASSERT(dst.GetBlobPieces(0).HasCompressedMetadata());
        UNIT_ASSERT(dst.GetBlobPieces(1).HasNotCompressedMarker());
        // Missing information must remain missing so the consumer rejects it.
        UNIT_ASSERT(!dst.GetBlobPieces(2).HasCompressedMetadata());
        UNIT_ASSERT(!dst.GetBlobPieces(2).HasNotCompressedMarker());
    }

    Y_UNIT_TEST(ShouldCorrectlyMergeStripedBitMaskSinglePartition)
    {
        const auto originalRange = TBlockRange64::WithLength(0, 6);
        const ui32 blocksPerStripe = 2;
        const ui32 partitionsCount = 1;

        TString dstMask;
        MergeStripedBitMask(
            originalRange,
            TBlockRange64::WithLength(0, 6),
            blocksPerStripe,
            partitionsCount,
            0,  // partitionId
            TString(1, char(0b110111)),
            dstMask
        );
        UNIT_ASSERT_VALUES_EQUAL(1, dstMask.size());
        UNIT_ASSERT_VALUES_EQUAL(0b00110111, ui8(dstMask[0]));
    }

    Y_UNIT_TEST(ShouldCorrectlyMergeStripedBitMaskMultiPartition)
    {
        const auto originalRange = TBlockRange64::WithLength(0, 11);
        const ui32 blocksPerStripe = 2;
        const ui32 partitionsCount = 3;

        /*
         block#  | 0 1 | 2 3 | 4 5 | 6 7 | 8 9 | 10 |
         part#   |  0  |  1  |  2  |  0  |  1  |  2 |
         byte    |        0              |     1    |
         */
        {
            // from part 0
            TString dstMask;
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 4),
                blocksPerStripe,
                partitionsCount,
                0,  // partitionId
                TString(1, char(0b1101)),
                dstMask
            );
            UNIT_ASSERT_VALUES_EQUAL(2, dstMask.size());
            UNIT_ASSERT_VALUES_EQUAL(0b11000001, ui8(dstMask[0]));
            UNIT_ASSERT_VALUES_EQUAL(0b00000000, ui8(dstMask[1]));
        }

        {
            // from part 1
            TString dstMask;
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 4),
                blocksPerStripe,
                partitionsCount,
                1,  // partitionId
                TString(1, char(0b1101)),
                dstMask
            );
            UNIT_ASSERT_VALUES_EQUAL(2, dstMask.size());
            UNIT_ASSERT_VALUES_EQUAL(0b00000100, ui8(dstMask[0]));
            UNIT_ASSERT_VALUES_EQUAL(0b00000011, ui8(dstMask[1]));
        }

        {
            // from part 2
            TString dstMask;
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 3),
                blocksPerStripe,
                partitionsCount,
                2,  // partitionId
                TString(1, char(0b111)),
                dstMask
            );
            UNIT_ASSERT_VALUES_EQUAL(2, dstMask.size());
            UNIT_ASSERT_VALUES_EQUAL(0b00110000, ui8(dstMask[0]));
            UNIT_ASSERT_VALUES_EQUAL(0b00000100, ui8(dstMask[1]));
        }

        {
            // from part 0
            TString dstMask;
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 4),
                blocksPerStripe,
                partitionsCount,
                0,  // partitionId
                TString(1, char(0b1111)),
                dstMask
            );

            // from part 1
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 4),
                blocksPerStripe,
                partitionsCount,
                1,  // partitionId
                TString(1, char(0b1111)),
                dstMask
            );

            // from part 2
            MergeStripedBitMask(
                originalRange,
                TBlockRange64::WithLength(0, 3),
                blocksPerStripe,
                partitionsCount,
                2,  // partitionId
                TString(1, char(0b111)),
                dstMask
            );
            UNIT_ASSERT_VALUES_EQUAL(2, dstMask.size());
            UNIT_ASSERT_VALUES_EQUAL(0b11111111, ui8(dstMask[0]));
            UNIT_ASSERT_VALUES_EQUAL(0b00000111, ui8(dstMask[1]));
        }
    }

    Y_UNIT_TEST(ShouldSplitFreshBlockRangeFromRelativeToGlobalIndices)
    {
        NProto::TFreshBlockRange freshData;
        freshData.SetStartIndex(5);
        freshData.SetBlocksCount(8);
        freshData.MutableBlocksContent()->append(TString(1024, 'X'));

        NProto::TDescribeBlocksResponse dst;
        SplitFreshBlockRangeFromRelativeToGlobalIndices(
            freshData,
            4, // blocksPerStripe
            128, // blockSize
            2, // partitionsCount
            0, // partitionId
            &dst);

        UNIT_ASSERT_VALUES_EQUAL(3, dst.FreshBlockRangesSize());

        const auto& range1 = dst.GetFreshBlockRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(9, range1.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(3, range1.GetBlocksCount());

        const auto& range2 = dst.GetFreshBlockRanges(1);
        UNIT_ASSERT_VALUES_EQUAL(16, range2.GetStartIndex());
        UNIT_ASSERT_VALUES_EQUAL(4, range2.GetBlocksCount());

        TString actualContent;
        for (size_t i = 0; i < dst.FreshBlockRangesSize(); ++i) {
            const auto& freshRange = dst.GetFreshBlockRanges(i);
            actualContent += freshRange.GetBlocksContent();
        }

        UNIT_ASSERT_VALUES_EQUAL(1024, actualContent.size());
        for (size_t i = 0; i < actualContent.size(); i++) {
            UNIT_ASSERT_VALUES_EQUAL('X', actualContent[i]);
        }
    }

    Y_UNIT_TEST(ShouldSplitBlobPieceRangeFromRelativeToGlobalIndices)
    {
        NProto::TRangeInBlob rangeInBlob;
        rangeInBlob.SetBlobOffset(10);
        rangeInBlob.SetBlockIndex(13);
        rangeInBlob.SetBlocksCount(1024);

        NProto::TBlobPiece dst;
        SplitBlobPieceRangeFromRelativeToGlobalIndices(
            rangeInBlob,
            4, // blocksPerStripe
            2, // partitionsCount
            0, // partitionId
            &dst);

        UNIT_ASSERT_VALUES_EQUAL(257, dst.RangesSize());

        const auto& range1 = dst.GetRanges(0);
        UNIT_ASSERT_VALUES_EQUAL(10, range1.GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(25, range1.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(3, range1.GetBlocksCount());

        const auto& range2 = dst.GetRanges(1);
        UNIT_ASSERT_VALUES_EQUAL(13, range2.GetBlobOffset());
        UNIT_ASSERT_VALUES_EQUAL(32, range2.GetBlockIndex());
        UNIT_ASSERT_VALUES_EQUAL(4, range2.GetBlocksCount());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
