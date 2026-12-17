#include "compressed_blob_write.h"

#include "config.h"

#include <cloud/filestore/config/storage.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/size_literals.h>
#include <util/string/printf.h>

namespace NCloud::NFileStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 BlockSize = 4_KB;

TBlobCompressionConfig MakeConfig(ui32 chunkSize, ui32 minSavedPercent)
{
    NProto::TStorageConfig proto;
    proto.SetBlobCompressionChunkSize(chunkSize);
    proto.SetBlobCompressionMinSavedPercent(minSavedPercent);

    auto config = MakeBlobCompressionConfig(TStorageConfig(proto), BlockSize);
    EXPECT_FALSE(HasError(config.GetError())) << FormatError(config.GetError());
    return config.GetResult();
}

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

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(TCompressedBlobWriteTest, ShouldUseConfigDefaults)
{
    const auto config = MakeBlobCompressionConfig(
        TStorageConfig(NProto::TStorageConfig()),
        BlockSize).GetResult();
    EXPECT_EQ(NCloud::NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE, config.Codec);
    EXPECT_EQ(BlockSize, config.BlockSize);
    EXPECT_EQ(16_KB, config.ChunkSize);
    EXPECT_EQ(13u, config.MinSavingsPercent);
    EXPECT_FALSE(config.HugeBlobs.has_value());
}

TEST(TCompressedBlobWriteTest, ShouldNormalizeConfig)
{
    auto config = MakeConfig(10000, 25);
    EXPECT_EQ(12_KB, config.ChunkSize);
    EXPECT_EQ(25u, config.MinSavingsPercent);

    config = MakeConfig(100, 0);
    EXPECT_EQ(BlockSize, config.ChunkSize);
    EXPECT_EQ(0u, config.MinSavingsPercent);

    NProto::TStorageConfig proto;
    proto.SetBlobCompressionCodec("zstd_1");
    config =
        MakeBlobCompressionConfig(TStorageConfig(proto), BlockSize).GetResult();
    EXPECT_EQ(NCloud::NProto::COMPRESSION_CODEC_ZSTD_1, config.Codec);
}

TEST(TCompressedBlobWriteTest, ShouldRejectUnknownCodec)
{
    NProto::TStorageConfig proto;
    proto.SetBlobCompressionCodec("no-such-codec");
    const auto config =
        MakeBlobCompressionConfig(TStorageConfig(proto), BlockSize);
    EXPECT_EQ(E_ARGUMENT, config.GetError().GetCode());
}

TEST(TCompressedBlobWriteTest, ShouldMeasureBlobCompression)
{
    const auto config = MakeConfig(64_KB, 12);
    const auto data = CompressibleData(256_KB) + TString(64_KB, 0);

    TBlobCompressionStats stats;
    const auto error = MeasureBlobCompression(config, data, stats);
    EXPECT_FALSE(HasError(error)) << FormatError(error);
    EXPECT_EQ(320_KB, stats.UncompressedBytes);
    EXPECT_GT(stats.CompressedBytesWritten, 0u);
    EXPECT_LT(stats.CompressedBytesWritten, 160_KB);
    EXPECT_EQ(64_KB, stats.ZeroBytes);
    EXPECT_EQ(stats.CompressedBytesWritten, stats.CompressedBytesCalculated);
}

TEST(TCompressedBlobWriteTest, ShouldFailToMeasureWithUnknownCodec)
{
    const auto data = CompressibleData(64_KB);

    TBlobCompressionStats stats;
    const auto error =
        MeasureBlobCompression(TBlobCompressionConfig(), data, stats);
    EXPECT_EQ(E_ARGUMENT, error.GetCode());
    EXPECT_EQ(0u, stats.UncompressedBytes);
    EXPECT_EQ(0u, stats.CompressedBytesWritten);
}

}   // namespace NCloud::NFileStore::NStorage
