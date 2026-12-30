#include "codec.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/string.h>
#include <util/string/cast.h>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename T>
T GetResultOrFail(TResultOrError<T> result)
{
    UNIT_ASSERT_C(!HasError(result.GetError()), FormatError(result.GetError()));
    return result.ExtractResult();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TCompressionCodecTest)
{
    Y_UNIT_TEST(ShouldKeepStoredValues)
    {
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            static_cast<int>(NProto::COMPRESSION_CODEC_NONE));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            static_cast<int>(NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE));
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            static_cast<int>(NProto::COMPRESSION_CODEC_SNAPPY));
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            static_cast<int>(NProto::COMPRESSION_CODEC_ZSTD_3));
        UNIT_ASSERT_VALUES_EQUAL(
            4,
            static_cast<int>(NProto::COMPRESSION_CODEC_ZSTD_1));
        UNIT_ASSERT_VALUES_EQUAL(
            5,
            static_cast<int>(NProto::COMPRESSION_CODEC_LZ4_HC_SAFE));
        UNIT_ASSERT_VALUES_EQUAL(
            6,
            static_cast<int>(NProto::COMPRESSION_CODEC_ZSTD_6));
        UNIT_ASSERT_VALUES_EQUAL(
            7,
            static_cast<int>(NProto::COMPRESSION_CODEC_ZSTD_7));
        UNIT_ASSERT_VALUES_EQUAL(
            8,
            static_cast<int>(NProto::COMPRESSION_CODEC_LZ4_HC6_SAFE));
    }

    Y_UNIT_TEST(ShouldParseCodecNames)
    {
        struct TCase
        {
            TStringBuf Name;
            NProto::ECompressionCodec Codec;
            TStringBuf CodecName;
        };

        const TCase cases[] = {
            {"lz4",
             NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE,
             "lz4-fast14-safe"},
            {"lz4-fast14-safe",
             NProto::COMPRESSION_CODEC_LZ4_FAST14_SAFE,
             "lz4-fast14-safe"},
            {"snappy", NProto::COMPRESSION_CODEC_SNAPPY, "snappy"},
            {"zstd", NProto::COMPRESSION_CODEC_ZSTD_3, "zstd_ctx_3"},
            {"zstd_3", NProto::COMPRESSION_CODEC_ZSTD_3, "zstd_ctx_3"},
            {"zstd_1", NProto::COMPRESSION_CODEC_ZSTD_1, "zstd_ctx_1"},
            {"lz4hc", NProto::COMPRESSION_CODEC_LZ4_HC_SAFE, "lz4-hc-safe"},
            {"lz4-hc-safe",
             NProto::COMPRESSION_CODEC_LZ4_HC_SAFE,
             "lz4-hc-safe"},
            {"zstd_6", NProto::COMPRESSION_CODEC_ZSTD_6, "zstd_ctx_6"},
            {"zstd_7", NProto::COMPRESSION_CODEC_ZSTD_7, "zstd_ctx_7"},
            {"lz4-hc6-safe",
             NProto::COMPRESSION_CODEC_LZ4_HC6_SAFE,
             "lz4-hc6-safe"}};

        for (const auto& test: cases) {
            const auto codec = GetResultOrFail(ParseCompressionCodec(test.Name));
            UNIT_ASSERT_C(test.Codec == codec, test.Name);
            UNIT_ASSERT_C(
                NBlockCodecs::Codec(test.CodecName) ==
                    GetResultOrFail(GetCompressionCodec(codec)),
                test.Name);
        }
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedCodecNames)
    {
        for (const TStringBuf name:
             {"",
              "unknown-codec",
              "null",
              "lz4-unknown",
              "lz4-fast14-fast",
              "lz4-hc-fast",
              "zstd_5",
              "zstd06_3",
              "zlib",
              "zlib-6",
              "lzma",
              "lzma-5",
              "bzip2",
              "bzip2-6",
              "fastlz",
              "fastlz-0",
              "brotli",
              "brotli_11"})
        {
            const auto error = ParseCompressionCodec(name).GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                error.GetCode(),
                FormatError(error));
            UNIT_ASSERT(!error.GetMessage().empty());
        }
    }

    Y_UNIT_TEST(ShouldReturnCodecForEveryStoredValue)
    {
        const TString data(4096, 'a');

        for (int value = NProto::ECompressionCodec_MIN;
             value <= NProto::ECompressionCodec_MAX;
             ++value)
        {
            const auto codec = static_cast<NProto::ECompressionCodec>(value);
            if (codec == NProto::COMPRESSION_CODEC_NONE) {
                continue;
            }

            const auto* blockCodec = GetResultOrFail(GetCompressionCodec(codec));
            UNIT_ASSERT_C(blockCodec, value);
            UNIT_ASSERT_VALUES_EQUAL_C(
                data,
                blockCodec->Decode(blockCodec->Encode(data)),
                value);
        }
    }

    Y_UNIT_TEST(ShouldKeepStoredFormatOfZstdCodecs)
    {
        struct TCase
        {
            NProto::ECompressionCodec Codec;
            TStringBuf BlockCodecName;
        };

        const TCase cases[] = {
            {NProto::COMPRESSION_CODEC_ZSTD_1, "zstd_1"},
            {NProto::COMPRESSION_CODEC_ZSTD_3, "zstd_3"},
            {NProto::COMPRESSION_CODEC_ZSTD_6, "zstd_6"},
            {NProto::COMPRESSION_CODEC_ZSTD_7, "zstd_7"}};

        TString text;
        TString noise;
        ui32 state = 1;
        for (ui32 i = 0; i < 2048; ++i) {
            text += "record ";
            text += ToString(i % 100);
            text += '\n';
            state = state * 1664525 + 1013904223;
            noise.append(reinterpret_cast<const char*>(&state), sizeof(state));
        }

        const TString payloads[] =
            {TString(), TString("a"), text, noise, TString(65536, '\0')};

        for (const auto& test: cases) {
            const auto* codec =
                GetResultOrFail(GetCompressionCodec(test.Codec));
            const auto* blockCodec = NBlockCodecs::Codec(test.BlockCodecName);
            UNIT_ASSERT_C(codec != blockCodec, test.BlockCodecName);

            for (const auto& data: payloads) {
                UNIT_ASSERT_VALUES_EQUAL_C(
                    data,
                    blockCodec->Decode(codec->Encode(data)),
                    codec->Name());
                UNIT_ASSERT_VALUES_EQUAL_C(
                    data,
                    codec->Decode(blockCodec->Encode(data)),
                    codec->Name());
            }
        }
    }

    Y_UNIT_TEST(ShouldRejectUnknownStoredValues)
    {
        for (const int value: {0, -1, NProto::ECompressionCodec_MAX + 1, 1000}) {
            const auto error =
                GetCompressionCodec(static_cast<NProto::ECompressionCodec>(value))
                    .GetError();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_ARGUMENT,
                error.GetCode(),
                FormatError(error));
        }
    }
}

}   // namespace NCloud
