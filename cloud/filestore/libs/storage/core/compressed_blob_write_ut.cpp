#include "compressed_blob_write.h"

#include "config.h"

#include <cloud/filestore/config/storage.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/size_literals.h>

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

}   // namespace NCloud::NFileStore::NStorage
