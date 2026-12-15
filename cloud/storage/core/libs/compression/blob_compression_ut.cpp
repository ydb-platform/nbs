#include "blob_compression.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <util/random/fast.h>
#include <util/string/printf.h>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlockSize = 4_KB;

constexpr auto Lz4 = NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE;

TString CompressibleData(size_t size)
{
    TString data;
    data.reserve(size);
    ui32 i = 0;
    while (data.size() < size) {
        data += Sprintf("line %010u: the quick brown fox\n", i++);
    }
    data.resize(size);
    return data;
}

TString RandomData(size_t size)
{
    TReallyFastRng32 rng(12345);
    TString data;
    data.ReserveAndResize(size);
    for (auto& c: data) {
        c = static_cast<char>(rng.GenRand());
    }
    return data;
}

TCompressedBlob CompressOrFail(
    NProto::ECompressionCodec codec,
    ui32 chunkSize,
    ui32 minSavedPercent,
    const TString& data,
    const TVector<ui32>& chunkSizes)
{
    auto result = CompressChunks(
        codec,
        BlockSize,
        chunkSize,
        minSavedPercent,
        data,
        chunkSizes);
    UNIT_ASSERT_C(!HasError(result.GetError()), FormatError(result.GetError()));
    return result.ExtractResult();
}

TBlobChunkLayout LayoutOrFail(const TCompressedBlob& blob)
{
    NProto::TBlobCompressionInfo info;
    UNIT_ASSERT(info.ParseFromString(blob.Info.SerializeAsString()));
    auto layout = TBlobChunkLayout::Create(info, blob.Content.size(), BlockSize);
    UNIT_ASSERT_C(!HasError(layout.GetError()), FormatError(layout.GetError()));
    return layout.ExtractResult();
}

TString DecompressOrFail(
    const TCompressedBlob& blob,
    ui32 firstChunk,
    ui32 lastChunk)
{
    const auto layout = LayoutOrFail(blob);

    TString out;
    out.ReserveAndResize(layout.GetSpanLength(firstChunk, lastChunk));
    const auto error = DecompressChunks(
        layout,
        TStringBuf(blob.Content).SubStr(
            layout.GetStoredChunkOffset(firstChunk),
            layout.GetStoredSpanLength(firstChunk, lastChunk)),
        firstChunk,
        lastChunk,
        TArrayRef<char>(out.begin(), out.size()));
    UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), error.GetMessage());
    return out;
}

ui32 ValidationCode(const NProto::TBlobCompressionInfo& info, ui64 blobSize)
{
    return TBlobChunkLayout::Create(info, blobSize, BlockSize)
        .GetError()
        .GetCode();
}

TRope MakeRope(TStringBuf data, size_t segmentSize)
{
    TRope rope;
    for (size_t offset = 0; offset < data.size(); offset += segmentSize) {
        rope.Insert(
            rope.End(),
            TRope(TString(data.SubStr(offset, segmentSize))));
    }
    return rope;
}

ui32 CompressionCode(
    ui32 blockSize,
    ui32 chunkSize,
    const TString& data,
    const TVector<ui32>& chunkSizes)
{
    return CompressChunks(Lz4, blockSize, chunkSize, 12, data, chunkSizes)
        .GetError()
        .GetCode();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TBlobCompressionTest)
{
    Y_UNIT_TEST(ShouldCheckWhetherCompressionIsWorthIt)
    {
        UNIT_ASSERT(IsWorthStoringCompressed(88, 100, 12));
        UNIT_ASSERT(!IsWorthStoringCompressed(89, 100, 12));
        UNIT_ASSERT(IsWorthStoringCompressed(97, 100, 3));
        UNIT_ASSERT(!IsWorthStoringCompressed(98, 100, 3));
        UNIT_ASSERT(IsWorthStoringCompressed(99, 100, 1));
        UNIT_ASSERT(!IsWorthStoringCompressed(100, 100, 1));
        UNIT_ASSERT(!IsWorthStoringCompressed(101, 100, 1));
        UNIT_ASSERT(IsWorthStoringCompressed(0, 100, 100));
        UNIT_ASSERT(!IsWorthStoringCompressed(1, 100, 100));

        UNIT_ASSERT(IsWorthStoringCompressed(99, 100, 0));
        UNIT_ASSERT(!IsWorthStoringCompressed(100, 100, 0));
        UNIT_ASSERT(!IsWorthStoringCompressed(101, 100, 0));

        UNIT_ASSERT(!IsWorthStoringCompressed(0, 100, 101));
        UNIT_ASSERT(!IsWorthStoringCompressed(0, 100, Max<ui32>()));
    }

    Y_UNIT_TEST(ShouldApplyMinSavingsPolicyToNonHugeBlobs)
    {
        struct TCase
        {
            ui64 OriginalSize;
            ui64 CompressedSize;
            ui64 MinSavingsPercent;
            bool Keep;
        };

        const ui64 largeSize = Max<ui32>() - 2;
        const TCase cases[] = {
            {100, 89, 10, true},
            {100, 90, 10, false},
            {100, 91, 10, false},
            {99, 89, 10, true},
            {99, 90, 10, false},
            {100, 99, 0, true},
            {100, 100, 0, false},
            {100, 101, 0, false},
            {100, 0, 100, false},
            {100, 0, Max<ui64>(), false},
            {0, 0, 0, false},
            {largeSize, largeSize / 2, 50, true},
            {largeSize, largeSize / 2 + 1, 50, false}};
        for (const auto& test: cases) {
            UNIT_ASSERT_VALUES_EQUAL(
                test.Keep,
                ShouldKeepCompressedBlob(
                    test.OriginalSize,
                    test.CompressedSize,
                    true /* isSsd */,
                    {},
                    NKikimr::TErasureType::CrcModeNone,
                    {0 /* blockSize */,
                     0 /* chunkSize */,
                     {} /* hugeBlobSlotSizes */,
                     0 /* hugeBlobHeaderSize */,
                     0 /* minHugeBlobPartSizeHDD */,
                     Max<ui32>(),
                     test.MinSavingsPercent}));
        }
    }

    Y_UNIT_TEST(ShouldKeepHugeBlobsOnlyInSmallerSlots)
    {
        const TVector<ui32> slots = {64, 128, 128, 256, Max<ui32>()};

        struct TCase
        {
            ui64 OriginalSize;
            ui64 CompressedSize;
            TVector<ui32> Slots;
            bool Keep;
        };

        const TCase cases[] = {
            {128, 64, slots, true},
            {129, 128, slots, true},
            {127, 64, slots, true},
            {128, 65, slots, false},
            {128, 128, slots, false},
            {64, 65, slots, false},
            {128, 63, slots, false},
            {256, 128, slots, true},
            {Max<ui32>(), 256, slots, true},
            {ui64(Max<ui32>()) + 1, 256, slots, false},
            {Max<ui64>(), 256, slots, false},
            {Max<ui32>(), Max<ui64>(), slots, false},
            {128, 64, {}, false},
            {128, 64, {64}, false},
            {64, 128, {64}, false}};
        for (const auto& test: cases) {
            UNIT_ASSERT_VALUES_EQUAL(
                test.Keep,
                ShouldKeepCompressedBlob(
                    test.OriginalSize,
                    test.CompressedSize,
                    true /* isSsd */,
                    {},
                    NKikimr::TErasureType::CrcModeNone,
                    {0 /* blockSize */,
                     0 /* chunkSize */,
                     test.Slots,
                     0 /* hugeBlobHeaderSize */,
                     0 /* minHugeBlobPartSizeHDD */,
                     64 /* minHugeBlobPartSizeSSD */,
                     Max<ui64>()}));
        }
    }

    Y_UNIT_TEST(ShouldAccountForEncodedPartLayout)
    {
        using TErasure = NKikimr::TErasureType;
        constexpr ui32 headerSize = 5;
        const TVector<ui32> slots = {32 + headerSize, 80, 256};

        struct TCase
        {
            TErasure::EErasureSpecies Erasure;
            TErasure::ECrcMode CrcMode;
            ui32 HeaderSize;
            ui32 OriginalSize;
            bool Keep;
        };

        const TCase cases[] = {
            {TErasure::ErasureNone,
             TErasure::CrcModeNone,
             headerSize,
             128,
             true},
            {TErasure::ErasureMirror3dc,
             TErasure::CrcModeNone,
             headerSize,
             128,
             true},
            {TErasure::ErasureMirror3of4,
             TErasure::CrcModeNone,
             headerSize,
             128,
             true},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeNone,
             headerSize,
             128,
             false},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeNone,
             headerSize,
             129,
             true},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeNone,
             headerSize,
             256,
             true},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeWholePart,
             headerSize,
             256,
             false},
            {TErasure::Erasure4Plus2Block, TErasure::CrcModeNone, 0, 256, true},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeNone,
             headerSize + 1,
             256,
             false},
            {TErasure::Erasure4Plus2Block,
             TErasure::CrcModeNone,
             Max<ui32>(),
             256,
             false}};
        for (const auto& test: cases) {
            const NKikimr::TBlobStorageGroupType groupType(test.Erasure);
            UNIT_ASSERT_VALUES_EQUAL_C(
                test.Keep,
                ShouldKeepCompressedBlob(
                    test.OriginalSize,
                    16 /* compressedSize */,
                    true /* isSsd */,
                    groupType,
                    test.CrcMode,
                    {0 /* blockSize */,
                     0 /* chunkSize */,
                     slots,
                     test.HeaderSize,
                     0 /* minHugeBlobPartSizeHDD */,
                     0 /* minHugeBlobPartSizeSSD */,
                     Max<ui64>()}),
                groupType.ToString()
                    << ": size=" << test.OriginalSize
                    << ", crc=" << static_cast<ui32>(test.CrcMode)
                    << ", header=" << test.HeaderSize);
        }
    }

    Y_UNIT_TEST(ShouldSelectPolicyAtHugeBlobThreshold)
    {
        const TVector<ui32> slots = {64, 128};

        struct TCase
        {
            ui32 Threshold;
            bool Keep;
        };

        const TCase cases[] = {
            {0, true},
            {64, true},
            {129, true},
            {65, false},
            {127, false},
            {128, false}};
        for (const auto& test: cases) {
            // The other medium's threshold gives the opposite decision.
            const ui32 otherThreshold = test.Keep ? 128 : 64;
            for (const bool isSsd: {false, true}) {
                const TBlobCompressionConfig config{
                    0 /* blockSize */,
                    0 /* chunkSize */,
                    slots,
                    0 /* hugeBlobHeaderSize */,
                    isSsd ? otherThreshold : test.Threshold,
                    isSsd ? test.Threshold : otherThreshold,
                    0 /* minSavingsPercent */};
                UNIT_ASSERT_VALUES_EQUAL(
                    test.Keep,
                    ShouldKeepCompressedBlob(
                        128,
                        64,
                        isSsd,
                        {},
                        NKikimr::TErasureType::CrcModeNone,
                        config));
            }
        }
    }

    Y_UNIT_TEST(ShouldApplyOnlyMinSavingsPolicyWithoutHugeBlobParams)
    {
        const TVector<ui32> slots = {64, 128};

        // a huge blob which becomes a non-huge one
        const ui64 originalSize = 128;
        const ui64 compressedSize = 32;

        const TBlobCompressionConfig hugeBlobRule{
            0 /* blockSize */,
            0 /* chunkSize */,
            slots,
            0 /* hugeBlobHeaderSize */,
            64 /* minHugeBlobPartSizeHDD */,
            64 /* minHugeBlobPartSizeSSD */,
            10 /* minSavingsPercent */};
        UNIT_ASSERT(!ShouldKeepCompressedBlob(
            originalSize,
            compressedSize,
            true /* isSsd */,
            {},
            NKikimr::TErasureType::CrcModeNone,
            hugeBlobRule));

        const TBlobCompressionConfig percentRule(
            Lz4,
            0 /* blockSize */,
            0 /* chunkSize */,
            10 /* minSavingsPercent */);
        UNIT_ASSERT(!percentRule.HugeBlobs);
        UNIT_ASSERT(ShouldKeepCompressedBlob(
            originalSize,
            compressedSize,
            true /* isSsd */,
            {},
            NKikimr::TErasureType::CrcModeNone,
            percentRule));

        UNIT_ASSERT(ShouldKeepCompressedBlob(100, 89, 10));
        UNIT_ASSERT(!ShouldKeepCompressedBlob(100, 90, 10));
        UNIT_ASSERT(!ShouldKeepCompressedBlob(100, 100, 10));
    }

    Y_UNIT_TEST(ShouldNormalizeConfig)
    {
        TBlobCompressionConfig config(
            Lz4,
            BlockSize,
            10000 /* chunkSize */,
            0 /* minSavingsPercent */);
        UNIT_ASSERT(!HasError(NormalizeBlobCompressionConfig(config)));
        UNIT_ASSERT_VALUES_EQUAL(12_KB, config.ChunkSize);

        config.ChunkSize = 0;
        UNIT_ASSERT(!HasError(NormalizeBlobCompressionConfig(config)));
        UNIT_ASSERT_VALUES_EQUAL(BlockSize, config.ChunkSize);

        config.ChunkSize = 16_KB;
        UNIT_ASSERT(!HasError(NormalizeBlobCompressionConfig(config)));
        UNIT_ASSERT_VALUES_EQUAL(16_KB, config.ChunkSize);

        config.ChunkSize = static_cast<ui64>(Max<ui32>()) + 1;
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            NormalizeBlobCompressionConfig(config).GetCode());

        config.ChunkSize = 16_KB;
        config.BlockSize = 0;
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            NormalizeBlobCompressionConfig(config).GetCode());

        config.BlockSize = BlockSize;
        config.Codec = NProto::COMPRESSION_CODEC_NONE;
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            NormalizeBlobCompressionConfig(config).GetCode());

        TBlobCompressionConfig hugeBlobRule{
            BlockSize,
            16_KB /* chunkSize */,
            {128, 64, 128} /* hugeBlobSlotSizes */,
            0 /* hugeBlobHeaderSize */,
            64 /* minHugeBlobPartSizeHDD */,
            64 /* minHugeBlobPartSizeSSD */,
            0 /* minSavingsPercent */};
        hugeBlobRule.Codec = Lz4;
        UNIT_ASSERT(!HasError(NormalizeBlobCompressionConfig(hugeBlobRule)));
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<ui32>{64, 128}),
            hugeBlobRule.HugeBlobs->SlotSizes);
    }

    Y_UNIT_TEST(ShouldSplitIntoChunks)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<ui32>(),
            SplitIntoChunks(TVector<ui32>(), 16_KB));
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<ui32>{16_KB, 16_KB, 8_KB}),
            SplitIntoChunks(TVector<ui32>{40_KB}, 16_KB));
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<ui32>{12_KB, 16_KB, 16_KB, 4_KB, 16_KB}),
            SplitIntoChunks(TVector<ui32>{12_KB, 32_KB, 0, 4_KB, 16_KB}, 16_KB));
        UNIT_ASSERT_VALUES_EQUAL(
            TVector<ui32>(),
            SplitIntoChunks(TVector<ui32>{40_KB}, 0));
    }

    Y_UNIT_TEST(ShouldCompressAndDecompressFullChunks)
    {
        const auto data = CompressibleData(1_MB + 24_KB);
        const auto chunkSizes =
            SplitIntoChunks(TVector<ui32>{1_MB + 24_KB}, 64_KB);
        const auto blob = CompressOrFail(Lz4, 64_KB, 12, data, chunkSizes);

        UNIT_ASSERT(Lz4 == blob.Info.GetCodec());
        UNIT_ASSERT(blob.Info.HasRegularChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            64_KB,
            blob.Info.GetRegularChunks().GetMaxUncompressedChunkSize());
        UNIT_ASSERT_VALUES_EQUAL(17, blob.Info.CompressedChunkSizesSize());
        UNIT_ASSERT_VALUES_EQUAL(
            24_KB,
            blob.Info.GetRegularChunks().GetLastUncompressedChunkSize());
        UNIT_ASSERT(blob.Content.size() < data.size() / 2);

        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT(GetCompressionCodec(Lz4).GetResult() == layout.GetCodec());
        UNIT_ASSERT_VALUES_EQUAL(17, layout.GetChunkCount());
        UNIT_ASSERT_VALUES_EQUAL(1_MB + 24_KB, layout.GetUncompressedSize());
        for (ui32 chunk = 0; chunk < layout.GetChunkCount(); ++chunk) {
            UNIT_ASSERT(!layout.IsRawChunk(chunk));
            UNIT_ASSERT_VALUES_EQUAL(
                chunk * 64_KB,
                layout.GetChunkOffset(chunk));
            UNIT_ASSERT_VALUES_EQUAL(
                chunk == 16 ? 24_KB : 64_KB,
                layout.GetChunkLength(chunk));
        }
        UNIT_ASSERT_VALUES_EQUAL(16, layout.GetChunkIndex(1_MB));
        UNIT_ASSERT_VALUES_EQUAL(16, layout.GetChunkIndex(1_MB + 24_KB - 1));
        UNIT_ASSERT_VALUES_EQUAL(15, layout.GetChunkIndex(1_MB - 1));

        UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 16));
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(128_KB, 192_KB),
            DecompressOrFail(blob, 2, 4));
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(1_MB, 24_KB),
            DecompressOrFail(blob, 16, 16));

        // a single chunk is the last one
        const auto small = CompressOrFail(
            Lz4,
            64_KB,
            12,
            data.substr(0, 8_KB),
            TVector<ui32>{8_KB});
        UNIT_ASSERT(small.Info.HasRegularChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            small.Info.GetRegularChunks().GetLastUncompressedChunkSize());
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(0, 8_KB),
            DecompressOrFail(small, 0, 0));
    }

    Y_UNIT_TEST(ShouldCompressChunksOfDifferentSizes)
    {
        const auto data = CompressibleData(108_KB);
        const auto chunkSizes =
            SplitIntoChunks(TVector<ui32>{12_KB, 40_KB, 4_KB, 52_KB}, 16_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            (TVector<ui32>{
                12_KB,
                16_KB, 16_KB, 8_KB,
                4_KB,
                16_KB, 16_KB, 16_KB, 4_KB}),
            chunkSizes);

        const auto blob = CompressOrFail(Lz4, 16_KB, 12, data, chunkSizes);
        UNIT_ASSERT(blob.Info.HasExplicitChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            9,
            blob.Info.GetExplicitChunks().UncompressedChunkSizesSize());

        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(9, layout.GetChunkCount());
        UNIT_ASSERT_VALUES_EQUAL(108_KB, layout.GetUncompressedSize());

        ui64 offset = 0;
        ui64 storedOffset = 0;
        for (ui32 chunk = 0; chunk < layout.GetChunkCount(); ++chunk) {
            UNIT_ASSERT_VALUES_EQUAL(offset, layout.GetChunkOffset(chunk));
            UNIT_ASSERT_VALUES_EQUAL(
                chunkSizes[chunk],
                layout.GetChunkLength(chunk));
            UNIT_ASSERT_VALUES_EQUAL(
                storedOffset,
                layout.GetStoredChunkOffset(chunk));
            UNIT_ASSERT_VALUES_EQUAL(
                blob.Info.GetCompressedChunkSizes(chunk),
                layout.GetStoredChunkLength(chunk));

            UNIT_ASSERT_VALUES_EQUAL(chunk, layout.GetChunkIndex(offset));
            UNIT_ASSERT_VALUES_EQUAL(
                chunk,
                layout.GetChunkIndex(offset + chunkSizes[chunk] - 1));

            UNIT_ASSERT_VALUES_EQUAL(
                data.substr(offset, chunkSizes[chunk]),
                DecompressOrFail(blob, chunk, chunk));

            offset += chunkSizes[chunk];
            storedOffset += blob.Info.GetCompressedChunkSizes(chunk);
        }

        UNIT_ASSERT_VALUES_EQUAL(
            blob.Content.size(),
            layout.GetStoredSpanLength(0, 8));
        UNIT_ASSERT_VALUES_EQUAL(
            blob.Info.GetCompressedChunkSizes(3)
                + blob.Info.GetCompressedChunkSizes(4),
            layout.GetStoredSpanLength(3, 4));

        UNIT_ASSERT_VALUES_EQUAL(108_KB, layout.GetSpanLength(0, 8));
        UNIT_ASSERT_VALUES_EQUAL(12_KB, layout.GetSpanLength(3, 4));

        UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 8));
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(44_KB, 28_KB),
            DecompressOrFail(blob, 3, 5));
    }

    Y_UNIT_TEST(ShouldKeepIncompressibleChunksRaw)
    {
        const auto data = CompressibleData(64_KB) + RandomData(32_KB)
            + CompressibleData(32_KB);
        const auto chunkSizes =
            SplitIntoChunks(TVector<ui32>{64_KB, 32_KB, 32_KB}, 16_KB);

        const auto blob = CompressOrFail(Lz4, 16_KB, 12, data, chunkSizes);

        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(8, layout.GetChunkCount());
        for (ui32 chunk = 0; chunk < layout.GetChunkCount(); ++chunk) {
            const bool raw = chunk == 4 || chunk == 5;
            UNIT_ASSERT_VALUES_EQUAL_C(raw, layout.IsRawChunk(chunk), chunk);
            if (raw) {
                UNIT_ASSERT_VALUES_EQUAL(
                    0,
                    blob.Info.GetCompressedChunkSizes(chunk));
                UNIT_ASSERT_VALUES_EQUAL(
                    16_KB,
                    layout.GetStoredChunkLength(chunk));
                UNIT_ASSERT_VALUES_EQUAL(
                    data.substr(layout.GetChunkOffset(chunk), 16_KB),
                    blob.Content.substr(
                        layout.GetStoredChunkOffset(chunk),
                        16_KB));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(
                    blob.Info.GetCompressedChunkSizes(chunk),
                    layout.GetStoredChunkLength(chunk));
                UNIT_ASSERT(layout.GetStoredChunkLength(chunk) < 16_KB);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(
            blob.Content.size(),
            layout.GetStoredSpanLength(0, 7));

        UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 7));
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(48_KB, 48_KB),
            DecompressOrFail(blob, 3, 5));
    }

    Y_UNIT_TEST(ShouldStopCompressionAndStoreRemainingChunksRaw)
    {
        for (const TVector<ui32>& chunkSizes:
             {TVector<ui32>{16_KB, 16_KB, 8_KB},
              TVector<ui32>{16_KB, 8_KB, 16_KB}})
        {
            for (const ui32 stopChunk: {0, 1, 2}) {
                TString data;
                for (ui32 chunk = 0; chunk < chunkSizes.size(); ++chunk) {
                    data += chunk == stopChunk
                                ? RandomData(chunkSizes[chunk])
                                : CompressibleData(chunkSizes[chunk]);
                }

                ui32 visitedChunks = 0;
                auto visitor = [&](ui64 compressedSize, ui64 size)
                {
                    ++visitedChunks;
                    return IsWorthStoringCompressed(compressedSize, size, 0)
                               ? ECompressDecision::CompressChunk
                               : ECompressDecision::StopBlobCompression;
                };
                auto result = CompressChunks(
                    Lz4,
                    BlockSize,
                    16_KB,
                    visitor,
                    data,
                    chunkSizes);
                UNIT_ASSERT_C(
                    !HasError(result.GetError()),
                    FormatError(result.GetError()));
                const auto blob = result.ExtractResult();

                UNIT_ASSERT_VALUES_EQUAL(stopChunk + 1, visitedChunks);
                const auto layout = LayoutOrFail(blob);
                UNIT_ASSERT_VALUES_EQUAL(3, layout.GetChunkCount());
                UNIT_ASSERT_VALUES_EQUAL(
                    chunkSizes[1] == 16_KB,
                    blob.Info.HasRegularChunks());
                for (ui32 chunk = 0; chunk < layout.GetChunkCount(); ++chunk) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        chunk >= stopChunk,
                        layout.IsRawChunk(chunk));
                }
                UNIT_ASSERT_VALUES_EQUAL(
                    data.substr(layout.GetChunkOffset(stopChunk)),
                    blob.Content.substr(
                        layout.GetStoredChunkOffset(stopChunk)));
                UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 2));
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectCompressionDecisionForNonShrinkingChunks)
    {
        const auto* codec = GetCompressionCodec(Lz4).GetResult();
        const TVector<ui32> chunkSizes = {16_KB};
        const auto visitor = [](ui64, ui64)
        {
            return ECompressDecision::CompressChunk;
        };

        bool sameSize = false;
        bool largerSize = false;
        for (ui32 run = 0; run < 320; ++run) {
            const auto data = RandomData(16_KB - run) + TString(run, 'a');
            const auto compressedSize = codec->Encode(data).size();
            if (compressedSize < data.size()) {
                continue;
            }
            sameSize |= compressedSize == data.size();
            largerSize |= compressedSize > data.size();

            const auto result = CompressChunks(
                Lz4,
                BlockSize,
                16_KB,
                visitor,
                data,
                chunkSizes);
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                result.GetError().GetCode(),
                run);
        }
        UNIT_ASSERT(sameSize);
        UNIT_ASSERT(largerSize);
    }

    Y_UNIT_TEST(ShouldNotStoreChunkCompressedIfItDoesNotShrink)
    {
        const auto data = RandomData(64_KB);
        const auto chunkSizes = SplitIntoChunks(TVector<ui32>{64_KB}, 16_KB);

        for (const ui32 minSavedPercent: {0, 12, 100, 101}) {
            const auto blob =
                CompressOrFail(Lz4, 16_KB, minSavedPercent, data, chunkSizes);
            UNIT_ASSERT_VALUES_EQUAL(data, blob.Content);

            const auto layout = LayoutOrFail(blob);
            for (ui32 chunk = 0; chunk < layout.GetChunkCount(); ++chunk) {
                UNIT_ASSERT(layout.IsRawChunk(chunk));
            }
            UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 3));
        }
    }

    Y_UNIT_TEST(ShouldNotStoreChunkCompressedIfItHasTheSameSize)
    {
        const auto* codec = GetCompressionCodec(Lz4).GetResult();
        const TVector<ui32> chunkSizes = {16_KB};

        // every extra byte of the run makes the compressed chunk smaller, at
        // some length it has exactly the size of its data
        bool sameSize = false;
        for (ui32 run = 0; run < 320; ++run) {
            const auto data = RandomData(16_KB - run) + TString(run, 'a');
            const auto blob = CompressOrFail(Lz4, 16_KB, 0, data, chunkSizes);
            UNIT_ASSERT_VALUES_EQUAL_C(data, DecompressOrFail(blob, 0, 0), run);

            if (codec->Encode(data).size() == data.size()) {
                sameSize = true;
                UNIT_ASSERT_VALUES_EQUAL_C(data, blob.Content, run);
            }
        }
        UNIT_ASSERT(sameSize);
    }

    Y_UNIT_TEST(ShouldApplyThresholdToSmallSavings)
    {
        // a run of equal bytes at the end of a random chunk compresses to a
        // few bytes: the chunk saves about 1.5% and about 6% of its size
        const auto small = RandomData(16_KB - 320) + TString(320, 'a');
        const auto large = RandomData(16_KB - 1100) + TString(1100, 'a');
        const TVector<ui32> chunkSizes = {16_KB};

        const auto isRaw = [&] (ui32 minSavedPercent, const TString& data) {
            const auto blob =
                CompressOrFail(Lz4, 16_KB, minSavedPercent, data, chunkSizes);
            UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 0));
            return LayoutOrFail(blob).IsRawChunk(0);
        };

        UNIT_ASSERT(!isRaw(0, small));
        UNIT_ASSERT(!isRaw(0, large));
        UNIT_ASSERT(isRaw(3, small));
        UNIT_ASSERT(!isRaw(3, large));
        UNIT_ASSERT(isRaw(12, small));
        UNIT_ASSERT(isRaw(12, large));
    }

    Y_UNIT_TEST(ShouldApplyThresholdToChunks)
    {
        // the first half of every chunk is compressible, the second is not:
        // every chunk saves about 30%
        TString data;
        for (ui32 i = 0; i < 4; ++i) {
            data += CompressibleData(8_KB) + RandomData(8_KB);
        }
        const auto chunkSizes = SplitIntoChunks(TVector<ui32>{64_KB}, 16_KB);

        auto blob = CompressOrFail(Lz4, 16_KB, 12, data, chunkSizes);
        for (ui32 chunk = 0; chunk < 4; ++chunk) {
            UNIT_ASSERT(!LayoutOrFail(blob).IsRawChunk(chunk));
        }
        UNIT_ASSERT(blob.Content.size() < 56_KB);
        UNIT_ASSERT_VALUES_EQUAL(data, DecompressOrFail(blob, 0, 3));

        blob = CompressOrFail(Lz4, 16_KB, 50, data, chunkSizes);
        for (ui32 chunk = 0; chunk < 4; ++chunk) {
            UNIT_ASSERT(LayoutOrFail(blob).IsRawChunk(chunk));
        }
        UNIT_ASSERT_VALUES_EQUAL(data, blob.Content);
    }

    Y_UNIT_TEST(ShouldCompressWithEveryCodec)
    {
        const auto data = CompressibleData(64_KB);
        const auto chunkSizes = SplitIntoChunks(TVector<ui32>{64_KB}, 16_KB);

        for (int value = NProto::ECompressionCodec_MIN;
             value <= NProto::ECompressionCodec_MAX;
             ++value)
        {
            const auto codec = static_cast<NProto::ECompressionCodec>(value);
            if (codec == NProto::COMPRESSION_CODEC_NONE) {
                continue;
            }

            const auto blob = CompressOrFail(codec, 16_KB, 12, data, chunkSizes);
            UNIT_ASSERT_C(codec == blob.Info.GetCodec(), value);
            UNIT_ASSERT(blob.Content.size() < data.size());
            UNIT_ASSERT_VALUES_EQUAL_C(
                data,
                DecompressOrFail(blob, 0, 3),
                value);
        }
    }

    Y_UNIT_TEST(ShouldRejectInvalidCompressionArguments)
    {
        const auto data = CompressibleData(32_KB);

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressChunks(
                NProto::COMPRESSION_CODEC_NONE,
                BlockSize,
                16_KB,
                12,
                data,
                TVector<ui32>{16_KB, 16_KB}).GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {16_KB, 0, 16_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {32_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {16_KB, 8_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {16_KB, 16_KB, 4_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CompressionCode(BlockSize, 16_KB, data, {16_KB, 16_KB}));

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(0, 16_KB, data, {16_KB, 16_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 0, data, {16_KB, 16_KB}));

        // 6_KB is a multiple of a 2_KB block, but not of a 4_KB one
        const TVector<ui32> smallChunks(8, 4_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 6_KB, data, smallChunks));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CompressionCode(2_KB, 6_KB, data, smallChunks));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            CompressionCode(BlockSize, 16_KB, data, {16_KB, 6_KB, 10_KB}));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            CompressionCode(2_KB, 16_KB, data, {16_KB, 6_KB, 10_KB}));
    }

    Y_UNIT_TEST(ShouldValidateChunkCoverageBeforeCallingCodec)
    {
        // Reject incomplete chunk coverage before the codec sees the data.
        const auto data = CompressibleData(16_KB);
        const TStringBuf tooLarge(data.data(), 3_GB);

        const auto result = CompressChunks(
            Lz4,
            BlockSize,
            16_KB,
            12,
            tooLarge,
            TVector<ui32>{16_KB});
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, result.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldValidateCompressionInfo)
    {
        // chunks of 16_KB, 8_KB and 16_KB: the sizes are stored explicitly
        const auto data = CompressibleData(40_KB);
        const auto blob = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{24_KB, 16_KB}, 16_KB));
        const ui64 blobSize = blob.Content.size();
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            blob.Info.GetExplicitChunks().UncompressedChunkSizesSize());

        UNIT_ASSERT_VALUES_EQUAL(S_OK, ValidationCode(blob.Info, blobSize));

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ValidationCode(NProto::TBlobCompressionInfo(), 0));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ValidationCode(blob.Info, blobSize + 1));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            TBlobChunkLayout::Create(blob.Info, blobSize, 0)
                .GetError()
                .GetCode());
        // the 8_KB chunk is not a multiple of a 16_KB block
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            TBlobChunkLayout::Create(blob.Info, blobSize, 16_KB)
                .GetError()
                .GetCode());

        auto info = blob.Info;
        info.SetCodec(NProto::COMPRESSION_CODEC_NONE);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.SetCodec(static_cast<NProto::ECompressionCodec>(1000));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.ClearExplicitChunks();
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.MutableExplicitChunks()->ClearUncompressedChunkSizes();
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.MutableExplicitChunks()->AddUncompressedChunkSizes(4_KB);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.ClearCompressedChunkSizes();
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.MutableExplicitChunks()->SetUncompressedChunkSizes(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        info = blob.Info;
        info.MutableExplicitChunks()->SetUncompressedChunkSizes(1, 8_KB - 1);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));

        // a raw chunk occupies its uncompressed size
        const ui64 otherChunks =
            blobSize - blob.Info.GetCompressedChunkSizes(1);
        info = blob.Info;
        info.SetCompressedChunkSizes(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, blobSize));
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            ValidationCode(info, otherChunks + 8_KB));

        // a compressed chunk is smaller than its data
        info.SetCompressedChunkSizes(1, 8_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ValidationCode(info, otherChunks + 8_KB));

        info.SetCompressedChunkSizes(1, 8_KB + 1);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ValidationCode(info, otherChunks + 8_KB + 1));

        // The regular layout stores the maximum and last chunk sizes.
        const auto full = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{40_KB}, 16_KB));
        const ui64 fullSize = full.Content.size();
        UNIT_ASSERT(full.Info.HasRegularChunks());
        UNIT_ASSERT_VALUES_EQUAL(
            8_KB,
            full.Info.GetRegularChunks().GetLastUncompressedChunkSize());
        UNIT_ASSERT_VALUES_EQUAL(S_OK, ValidationCode(full.Info, fullSize));

        info = full.Info;
        info.MutableRegularChunks()->SetMaxUncompressedChunkSize(0);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, fullSize));

        info = full.Info;
        info.MutableRegularChunks()->SetMaxUncompressedChunkSize(16_KB + 1);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, fullSize));

        info = full.Info;
        info.MutableRegularChunks()->SetLastUncompressedChunkSize(0);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, fullSize));

        info = full.Info;
        info.MutableRegularChunks()->SetLastUncompressedChunkSize(8_KB + 1);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, fullSize));

        info = full.Info;
        info.MutableRegularChunks()->SetLastUncompressedChunkSize(32_KB);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, ValidationCode(info, fullSize));

        // the last chunk is stored larger than LastUncompressedChunkSize
        info = full.Info;
        info.MutableRegularChunks()->SetLastUncompressedChunkSize(4_KB);
        info.SetCompressedChunkSizes(2, 4_KB + 1);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            ValidationCode(
                info,
                fullSize + 4_KB + 1 - full.Info.GetCompressedChunkSizes(2)));
    }

    Y_UNIT_TEST(ShouldReportDecompressionErrors)
    {
        const auto data = CompressibleData(40_KB) + RandomData(16_KB);
        const auto blob = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{40_KB, 16_KB}, 16_KB));
        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(4, layout.GetChunkCount());
        UNIT_ASSERT(layout.IsRawChunk(3));

        TString buffer;
        buffer.ReserveAndResize(layout.GetSpanLength(0, 3));
        const TArrayRef<char> out(buffer.begin(), buffer.size());

        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(layout, blob.Content, 2, 1, out).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(layout, blob.Content, 0, 4, out).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(
                layout,
                blob.Content,
                0,
                2,
                out.first(layout.GetSpanLength(0, 2))).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(
                layout,
                blob.Content,
                0,
                3,
                out.first(out.size() - 1)).GetCode());

        auto corrupted = blob.Content;
        for (size_t i = 16; i < layout.GetStoredChunkOffset(3); i += 7) {
            corrupted[i] = ~corrupted[i];
        }
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(layout, corrupted, 0, 3, out).GetCode());

        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            DecompressChunks(layout, blob.Content, 0, 3, out).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(data, buffer);

        const auto chunk = [&] (ui32 i) {
            return TStringBuf(blob.Content).SubStr(
                layout.GetStoredChunkOffset(i),
                layout.GetStoredChunkLength(i));
        };

        const auto chunkOut = out.first(16_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunk(layout, 4, chunk(1), chunkOut).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunk(
                layout,
                1,
                chunk(1).Head(chunk(1).size() - 1),
                chunkOut).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunk(layout, 1, chunk(1), out.first(16_KB - 1))
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            DecompressChunk(layout, 1, chunk(1), chunkOut).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            data.substr(16_KB, 16_KB),
            TStringBuf(chunkOut.data(), chunkOut.size()));

        // chunk 2 is 8_KB: a frame which declares another length is rejected
        auto wrong = blob;
        wrong.Info.SetCompressedChunkSizes(
            2,
            blob.Info.GetCompressedChunkSizes(1));
        wrong.Content = TString::Join(chunk(0), chunk(1), chunk(1), chunk(3));
        const auto wrongLayout = LayoutOrFail(wrong);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunk(wrongLayout, 2, chunk(1), out.first(8_KB))
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunks(wrongLayout, wrong.Content, 0, 3, out).GetCode());

        // a layout which failed to build has no chunks
        const auto failed = TBlobChunkLayout::Create(
            blob.Info,
            blob.Content.size() + 1,
            BlockSize);
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, failed.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, failed.GetResult().GetChunkCount());
        UNIT_ASSERT_VALUES_EQUAL(0, failed.GetResult().GetUncompressedSize());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            DecompressChunk(failed.GetResult(), 0, chunk(0), chunkOut)
                .GetCode());
    }

    Y_UNIT_TEST(ShouldExtractContiguousDataFromRope)
    {
        const auto data = CompressibleData(8_KB);
        TRope rope;
        for (size_t offset = 0; offset < data.size(); offset += 1_KB) {
            rope.Insert(rope.End(), TRope(data.substr(offset, 1_KB)));
        }

        TRope::TConstIterator iter = rope.Begin();
        TBuffer buffer;

        // inside one segment: a view of the rope data
        auto piece = ExtractContiguous(iter, 1000, buffer);
        UNIT_ASSERT_VALUES_EQUAL(data.substr(0, 1000), piece);
        UNIT_ASSERT(buffer.Empty());

        // up to the end of the segment
        piece = ExtractContiguous(iter, 24, buffer);
        UNIT_ASSERT_VALUES_EQUAL(data.substr(1000, 24), piece);
        UNIT_ASSERT(buffer.Empty());

        // across segments: a copy
        piece = ExtractContiguous(iter, 3_KB + 1, buffer);
        UNIT_ASSERT_VALUES_EQUAL(data.substr(1_KB, 3_KB + 1), piece);
        UNIT_ASSERT(piece.data() == buffer.Data());

        piece = ExtractContiguous(iter, 4_KB - 1, buffer);
        UNIT_ASSERT_VALUES_EQUAL(data.substr(4_KB + 1), piece);
        UNIT_ASSERT(iter == rope.End());
    }

    Y_UNIT_TEST(ShouldFindChunks)
    {
        // regular chunks of 16_KB with a last chunk of 8_KB, explicit chunks
        // of 12_KB, 16_KB and 12_KB
        const auto data = CompressibleData(40_KB);
        const TVector<TVector<ui32>> chunkSizes = {
            {16_KB, 16_KB, 8_KB},
            {12_KB, 16_KB, 12_KB}};
        for (const auto& sizes: chunkSizes) {
            const auto blob = CompressOrFail(Lz4, 16_KB, 12, data, sizes);
            const auto layout = LayoutOrFail(blob);
            UNIT_ASSERT_VALUES_EQUAL(40_KB, layout.GetUncompressedSize());

            ui64 offset = 0;
            for (ui32 chunk = 0; chunk < sizes.size(); ++chunk) {
                UNIT_ASSERT_VALUES_EQUAL(offset, layout.GetChunkOffset(chunk));
                UNIT_ASSERT_VALUES_EQUAL(
                    sizes[chunk],
                    layout.GetChunkLength(chunk));

                const ui64 last = offset + sizes[chunk] - 1;
                UNIT_ASSERT_VALUES_EQUAL(chunk, layout.GetChunkIndex(offset));
                UNIT_ASSERT_VALUES_EQUAL(chunk, layout.GetChunkIndex(last));
                for (const auto hint: TVector<std::optional<ui32>>{
                         std::nullopt, 0, 1, 2})
                {
                    UNIT_ASSERT_VALUES_EQUAL(
                        chunk,
                        FindChunk(layout, hint, offset));
                    UNIT_ASSERT_VALUES_EQUAL(
                        chunk,
                        FindChunk(layout, hint, last));
                }
                offset += sizes[chunk];
            }
            UNIT_ASSERT_VALUES_EQUAL(40_KB, layout.GetSpanLength(0, 2));
            UNIT_ASSERT_VALUES_EQUAL(
                sizes[1] + sizes[2],
                layout.GetSpanLength(1, 2));
        }
    }

    Y_UNIT_TEST(ShouldReadStoredChunksFromRope)
    {
        const auto data = CompressibleData(32_KB) + RandomData(16_KB)
            + CompressibleData(8_KB);
        const auto blob = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{32_KB, 16_KB, 8_KB}, 16_KB));
        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(4, layout.GetChunkCount());
        UNIT_ASSERT(layout.IsRawChunk(2));

        // chunks 1..3, in one segment and in segments of 1000 bytes
        const auto stored = TStringBuf(blob.Content).SubStr(
            layout.GetStoredChunkOffset(1),
            layout.GetStoredSpanLength(1, 3));
        for (const size_t segmentSize: TVector<size_t>{stored.size(), 1000}) {
            TRope rope;
            for (size_t offset = 0; offset < stored.size();
                 offset += segmentSize)
            {
                rope.Insert(
                    rope.End(),
                    TRope(TString(stored.SubStr(offset, segmentSize))));
            }

            TStoredChunkReader reader(layout, rope);
            UNIT_ASSERT_VALUES_EQUAL(stored.size(), reader.GetRemainingBytes());
            for (ui32 chunk = 1; chunk < 4; ++chunk) {
                const auto chunkData = reader.ReadChunk(chunk);
                UNIT_ASSERT_VALUES_EQUAL_C(
                    S_OK,
                    chunkData.GetError().GetCode(),
                    chunkData.GetError().GetMessage());
                UNIT_ASSERT_VALUES_EQUAL(
                    data.substr(
                        layout.GetChunkOffset(chunk),
                        layout.GetChunkLength(chunk)),
                    chunkData.GetResult());
            }
            UNIT_ASSERT_VALUES_EQUAL(0, reader.GetRemainingBytes());

            // the rope has no more data
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                reader.ReadChunk(0).GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                reader.ReadChunk(4).GetError().GetCode());
        }

        // the bytes of the raw chunk are not a frame of chunk 0
        TRope rope(TString(
            TStringBuf(blob.Content).SubStr(layout.GetStoredChunkOffset(2))));
        TStoredChunkReader reader(layout, rope);
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            reader.ReadChunk(0).GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldFindChunkSpans)
    {
        // five chunks of 16_KB and a chunk of 8_KB
        const auto data = CompressibleData(88_KB);
        const auto blob = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{88_KB}, 16_KB));
        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(6, layout.GetChunkCount());

        const auto dump = [&] (const TVector<TBlobRange>& ranges) {
            const auto spans = FindChunkSpans(layout, ranges);
            UNIT_ASSERT_C(
                !HasError(spans.GetError()),
                FormatError(spans.GetError()));

            TStringBuilder out;
            for (const auto& span: spans.GetResult()) {
                out << span.FirstChunk << "-" << span.LastChunk << " ";
            }
            return TString(out);
        };

        const auto code = [&] (const TVector<TBlobRange>& ranges) {
            return FindChunkSpans(layout, ranges).GetError().GetCode();
        };

        UNIT_ASSERT_VALUES_EQUAL("", dump({}));
        UNIT_ASSERT_VALUES_EQUAL("0-0 ", dump({{0, 4_KB}}));
        UNIT_ASSERT_VALUES_EQUAL("5-5 ", dump({{84_KB, 4_KB}}));
        UNIT_ASSERT_VALUES_EQUAL(
            "0-0 ",
            dump({{0, 4_KB}, {4_KB, 4_KB}, {12_KB, 4_KB}}));
        // a range which covers several chunks
        UNIT_ASSERT_VALUES_EQUAL("0-2 ", dump({{12_KB, 24_KB}}));
        UNIT_ASSERT_VALUES_EQUAL("0-5 ", dump({{0, 88_KB}}));
        UNIT_ASSERT_VALUES_EQUAL("1-1 ", dump({{16_KB, 16_KB}}));
        // adjacent chunks are joined
        UNIT_ASSERT_VALUES_EQUAL("0-1 ", dump({{12_KB, 4_KB}, {16_KB, 4_KB}}));
        UNIT_ASSERT_VALUES_EQUAL(
            "0-3 ",
            dump({{100, 200}, {12_KB, 24_KB}, {60_KB, 1}}));
        UNIT_ASSERT_VALUES_EQUAL(
            "0-0 2-3 5-5 ",
            dump({{4_KB, 4_KB}, {32_KB, 28_KB}, {84_KB, 4_KB}}));

        // outside of the blob
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, code({{88_KB, 1}}));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, code({{84_KB, 4_KB + 1}}));
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, code({{0, Max<ui64>()}}));
        // empty
        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, code({{4_KB, 0}}));
        // not in ascending order
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            code({{16_KB, 4_KB}, {0, 4_KB}}));
        // overlapping
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            code({{0, 8_KB}, {4_KB, 8_KB}}));
    }

    Y_UNIT_TEST(ShouldReadRangesFromChunks)
    {
        // chunks 0, 1, 3 and 4 are compressed, chunk 2 is raw, chunk 5 has
        // 8_KB
        const auto data = CompressibleData(32_KB) + RandomData(16_KB)
            + CompressibleData(40_KB);
        const auto blob = CompressOrFail(
            Lz4,
            16_KB,
            12,
            data,
            SplitIntoChunks(TVector<ui32>{32_KB, 16_KB, 40_KB}, 16_KB));
        const auto layout = LayoutOrFail(blob);
        UNIT_ASSERT_VALUES_EQUAL(6, layout.GetChunkCount());
        UNIT_ASSERT(layout.IsRawChunk(2));

        const auto storedBytes = [&] (const TVector<TBlobRange>& ranges) {
            const auto spans = FindChunkSpans(layout, ranges);
            UNIT_ASSERT_C(
                !HasError(spans.GetError()),
                FormatError(spans.GetError()));

            TString stored;
            for (const auto& span: spans.GetResult()) {
                stored += TStringBuf(blob.Content).SubStr(
                    layout.GetStoredChunkOffset(span.FirstChunk),
                    layout.GetStoredSpanLength(
                        span.FirstChunk,
                        span.LastChunk));
            }
            return stored;
        };

        // the pieces of every range, in the order they come
        using TPieces = TVector<TVector<TString>>;

        const auto read = [&] (
            const TVector<TBlobRange>& ranges,
            const TRope& rope,
            TPieces* pieces)
        {
            pieces->assign(ranges.size(), {});
            return ReadRangesFromChunks(
                layout,
                rope,
                ranges,
                [&] (size_t rangeIndex, ui64 offsetInRange, TStringBuf piece) {
                    ui64 expectedOffset = 0;
                    for (const auto& prev: (*pieces)[rangeIndex]) {
                        expectedOffset += prev.size();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(expectedOffset, offsetInRange);
                    (*pieces)[rangeIndex].emplace_back(piece);
                });
        };

        // chunks 0-2 and chunk 5; the third range crosses two chunk boundaries
        const TVector<TBlobRange> ranges = {
            {4_KB, 4_KB},
            {12_KB, 100},
            {14_KB, 22_KB},
            {44_KB, 4_KB},
            {84_KB + 1, 4_KB - 1}};
        const auto stored = storedBytes(ranges);
        UNIT_ASSERT_VALUES_EQUAL(
            layout.GetStoredSpanLength(0, 2) + layout.GetStoredChunkLength(5),
            stored.size());

        // in one segment and in segments of 1000 bytes
        for (const size_t segmentSize: TVector<size_t>{stored.size(), 1000}) {
            TPieces pieces;
            const auto error =
                read(ranges, MakeRope(stored, segmentSize), &pieces);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                error.GetCode(),
                error.GetMessage());

            for (size_t i = 0; i < ranges.size(); ++i) {
                TString actual;
                for (const auto& piece: pieces[i]) {
                    actual += piece;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(
                    data.substr(ranges[i].Offset, ranges[i].Length),
                    actual,
                    "range " << i);
            }

            UNIT_ASSERT_VALUES_EQUAL(1, pieces[0].size());
            UNIT_ASSERT_VALUES_EQUAL(1, pieces[1].size());
            UNIT_ASSERT_VALUES_EQUAL(3, pieces[2].size());
            UNIT_ASSERT_VALUES_EQUAL(2_KB, pieces[2][0].size());
            UNIT_ASSERT_VALUES_EQUAL(16_KB, pieces[2][1].size());
            UNIT_ASSERT_VALUES_EQUAL(4_KB, pieces[2][2].size());
        }

        TPieces pieces;

        // nothing to read
        UNIT_ASSERT_VALUES_EQUAL(S_OK, read({}, TRope(), &pieces).GetCode());

        // the last chunk is not complete
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            read(
                ranges,
                MakeRope(stored.substr(0, stored.size() - 1), 1000),
                &pieces).GetCode());

        // there is data after the last chunk
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            read(ranges, MakeRope(stored + "x", 1000), &pieces).GetCode());

        // outside of the blob
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            read({{84_KB, 8_KB}}, MakeRope(stored, 1000), &pieces).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, pieces[0].size());

        // not in ascending order
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            read(
                {{12_KB, 4_KB}, {4_KB, 4_KB}},
                MakeRope(storedBytes({{4_KB, 4_KB}}), 1000),
                &pieces).GetCode());

        // the bytes of the raw chunk are not a frame of chunk 0
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            read(
                {{0, 4_KB}},
                MakeRope(storedBytes({{32_KB, 4_KB}}), 1000),
                &pieces).GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, pieces[0].size());
    }

    Y_UNIT_TEST(ShouldEstimateCompressedSize)
    {
        const auto* codec = GetCompressionCodec(Lz4).GetResult();

        const auto compressible = CompressibleData(64_KB);
        const ui64 whole = EstimateCompressedSize(*codec, compressible, 64_KB);
        const ui64 chunked = EstimateCompressedSize(*codec, compressible, 4_KB);
        UNIT_ASSERT(whole < 32_KB);
        UNIT_ASSERT(whole < chunked);
        UNIT_ASSERT(chunked < 64_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            CompressOrFail(
                Lz4,
                4_KB,
                1,
                compressible,
                SplitIntoChunks(TVector<ui32>{64_KB}, 4_KB)).Content.size(),
            chunked);

        // the estimate is at most the size of the data
        const auto random = RandomData(64_KB);
        UNIT_ASSERT_VALUES_EQUAL(
            64_KB,
            EstimateCompressedSize(*codec, random, 16_KB));
        UNIT_ASSERT_VALUES_EQUAL(0, EstimateCompressedSize(*codec, {}, 16_KB));
    }
}

}   // namespace NCloud
