#include "encryptor.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/hex.h>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString DefaultEncryptionKey = "01234567890123456789012345678901";

const TString DefaultEncryptionKey256 =
    "0123456789012345678901234567890123456789012345678901234567890123";

////////////////////////////////////////////////////////////////////////////////

// IEEE 1619-2007 Annex B test vectors. All of them use the plaintext
// 00 01 02 .. ff 00 01 02 .. ff (512 bytes); the data unit sequence number is
// the tweak and is passed as the block index.

struct TXtsTestVector
{
    TStringBuf Name;
    TStringBuf Key1;
    TStringBuf Key2;
    ui64 DataUnitSequenceNumber = 0;
    TStringBuf Ciphertext;
};

const TStringBuf XtsAes128Key1 = "27182818284590452353602874713526";
const TStringBuf XtsAes128Key2 = "31415926535897932384626433832795";

const TStringBuf XtsAes256Key1 =
    "2718281828459045235360287471352662497757247093699959574966967627";
const TStringBuf XtsAes256Key2 =
    "3141592653589793238462643383279502884197169399375105820974944592";

const TXtsTestVector XtsTestVectors[] = {
    {
        .Name = "XTS-AES-128 vector 4",
        .Key1 = XtsAes128Key1,
        .Key2 = XtsAes128Key2,
        .DataUnitSequenceNumber = 0,
        .Ciphertext =
            "27a7479befa1d476489f308cd4cfa6e2a96e4bbe3208ff25287dd3819616e89c"
            "c78cf7f5e543445f8333d8fa7f56000005279fa5d8b5e4ad40e736ddb4d35412"
            "328063fd2aab53e5ea1e0a9f332500a5df9487d07a5c92cc512c8866c7e860ce"
            "93fdf166a24912b422976146ae20ce846bb7dc9ba94a767aaef20c0d61ad0265"
            "5ea92dc4c4e41a8952c651d33174be51a10c421110e6d81588ede82103a252d8"
            "a750e8768defffed9122810aaeb99f9172af82b604dc4b8e51bcb08235a6f434"
            "1332e4ca60482a4ba1a03b3e65008fc5da76b70bf1690db4eae29c5f1badd03c"
            "5ccf2a55d705ddcd86d449511ceb7ec30bf12b1fa35b913f9f747a8afd1b130e"
            "94bff94effd01a91735ca1726acd0b197c4e5b03393697e126826fb6bbde8ecc"
            "1e08298516e2c9ed03ff3c1b7860f6de76d4cecd94c8119855ef5297ca67e9f3"
            "e7ff72b1e99785ca0a7e7720c5b36dc6d72cac9574c8cbbc2f801e23e56fd344"
            "b07f22154beba0f08ce8891e643ed995c94d9a69c9f1b5f499027a78572aeebd"
            "74d20cc39881c213ee770b1010e4bea718846977ae119f7a023ab58cca0ad752"
            "afe656bb3c17256a9f6e9bf19fdd5a38fc82bbe872c5539edb609ef4f79c203e"
            "bb140f2e583cb2ad15b4aa5b655016a8449277dbd477ef2c8d6c017db738b18d"
            "eb4a427d1923ce3ff262735779a418f20a282df920147beabe421ee5319d0568",
    },
    {
        .Name = "XTS-AES-128 vector 5",
        .Key1 = XtsAes128Key1,
        .Key2 = XtsAes128Key2,
        .DataUnitSequenceNumber = 1,
        .Ciphertext =
            "bbf9d6a74a7465fee20f42adf9a623fc954f3b55587e8e429eec6f71e738a390"
            "da576ccc19670f29e747f6e9ff39f6c6805e329ddfa47fa14055092c83c0d8fc"
            "3877279c19c9cdf8a305b1673e89b08333d562a1a1b38e35085932f29cb55450"
            "d9fba27eae1c46d496c35520e79e535032607edf769f0602787f739a222c8e2a"
            "3e3094a959afea6dac53be6e388f21d4ccbe2b72e2929d42b66d10167ca11dc1"
            "457ae1bf1f72f333e18e8426a7f626665ca6de8eff8efd6e61a6ec33f0f4da51"
            "dc874f75b11e9a7880e6dd9c2c17cf770238626397f900dd6c724b85ec0ca8b7"
            "33d27d7b8987a65b0f932f892f2e3365a3c26bde987e982ab56cab63769542f4"
            "acf3d3f1200298ff25ee2aa0e3104843a27541ad9cf952352fa91774d1641a1e"
            "a2756959c45799375cc14b9715ee21868d2179f9eb9ae18b35c7366e4b4e28d8"
            "f94e42c7faf5a8f568f3b66d4d2e29ceea327925d1c6d8e6d6ba93c062c5294c"
            "b87c292133fa11a47208f12fbd927398b88a660ab293f40ce97f28067e3e5d90"
            "2dc3d6fa49f082d5f3e07185e3504a3c86b12154a8c2e862b3dcc87a8da047e7"
            "78d49ceebf8702521bbdf3db83ff996bc1189abd2889bd150f6fb4b54a4aacad"
            "bb2538e240e0d3ab1d22b0df4f65f7654f0364ba25f25f780f98c7a74c6f40a1"
            "4215c1da70bf067c79ab21d92839eb959b1c84a52a6a5dc065db2496fc4e84cb",
    },
    {
        .Name = "XTS-AES-256 vector 10",
        .Key1 = XtsAes256Key1,
        .Key2 = XtsAes256Key2,
        .DataUnitSequenceNumber = 0xff,
        .Ciphertext =
            "1c3b3a102f770386e4836c99e370cf9bea00803f5e482357a4ae12d414a3e63b"
            "5d31e276f8fe4a8d66b317f9ac683f44680a86ac35adfc3345befecb4bb188fd"
            "5776926c49a3095eb108fd1098baec70aaa66999a72a82f27d848b21d4a741b0"
            "c5cd4d5fff9dac89aeba122961d03a757123e9870f8acf1000020887891429ca"
            "2a3e7a7d7df7b10355165c8b9a6d0a7de8b062c4500dc4cd120c0f7418dae3d0"
            "b5781c34803fa75421c790dfe1de1834f280d7667b327f6c8cd7557e12ac3a0f"
            "93ec05c52e0493ef31a12d3d9260f79a289d6a379bc70c50841473d1a8cc81ec"
            "583e9645e07b8d9670655ba5bbcfecc6dc3966380ad8fecb17b6ba02469a020a"
            "84e18e8f84252070c13e9f1f289be54fbc481457778f616015e1327a02b140f1"
            "505eb309326d68378f8374595c849d84f4c333ec4423885143cb47bd71c5edae"
            "9be69a2ffeceb1bec9de244fbe15992b11b77c040f12bd8f6a975a44a0f90c29"
            "a9abc3d4d893927284c58754cce294529f8614dcd2aba991925fedc4ae74ffac"
            "6e333b93eb4aff0479da9a410e4450e0dd7ae4c6e2910900575da401fc07059f"
            "645e8b7e9bfdef33943054ff84011493c27b3429eaedb4ed5376441a77ed4385"
            "1ad77f16f541dfd269d50d6a5f14fb0aab1cbb4c1550be97f7ab4066193c4caa"
            "773dad38014bd2092fa755c824bb5e54c4f36ffda9fcea70b9c6e693e148c151",
    },
    {
        .Name = "XTS-AES-256 vector 11",
        .Key1 = XtsAes256Key1,
        .Key2 = XtsAes256Key2,
        .DataUnitSequenceNumber = 0xffff,
        .Ciphertext =
            "77a31251618a15e6b92d1d66dffe7b50b50bad552305ba0217a610688eff7e11"
            "e1d0225438e093242d6db274fde801d4cae06f2092c728b2478559df58e837c2"
            "469ee4a4fa794e4bbc7f39bc026e3cb72c33b0888f25b4acf56a2a9804f1ce6d"
            "3d6e1dc6ca181d4b546179d55544aa7760c40d06741539c7e3cd9d2f6650b201"
            "3fd0eeb8c2b8e3d8d240ccae2d4c98320a7442e1c8d75a42d6e6cfa4c2eca179"
            "8d158c7aecdf82490f24bb9b38e108bcda12c3faf9a21141c3613b58367f922a"
            "aa26cd22f23d708dae699ad7cb40a8ad0b6e2784973dcb605684c08b8d6998c6"
            "9aac049921871ebb65301a4619ca80ecb485a31d744223ce8ddc2394828d6a80"
            "470c092f5ba413c3378fa6054255c6f9df4495862bbb3287681f931b687c888a"
            "bf844dfc8fc28331e579928cd12bd2390ae123cf03818d14dedde5c0c24c8ab0"
            "18bfca75ca096f2d531f3d1619e785f1ada437cab92e980558b3dce1474afb75"
            "bfedbf8ff54cb2618e0244c9ac0d3c66fb51598cd2db11f9be39791abe447c63"
            "094f7c453b7ff87cb5bb36b7c79efb0872d17058b83b15ab0866ad8a58656c5a"
            "7e20dbdf308b2461d97c0ec0024a2715055249cf3b478ddd4740de654f75ca68"
            "6e0d7345c69ed50cdc2a8b332b1f8824108ac937eb050585608ee734097fc090"
            "54fbff89eeaeea791f4a7ab1f9868294a4f9e27b42af8100cb9d59cef9645803",
    },
    {
        .Name = "XTS-AES-256 vector 14",
        .Key1 = XtsAes256Key1,
        .Key2 = XtsAes256Key2,
        .DataUnitSequenceNumber = 0xffffffffff,
        .Ciphertext =
            "64497e5a831e4a932c09be3e5393376daa599548b816031d224bbf50a818ed23"
            "50eae7e96087c8a0db51ad290bd00c1ac1620857635bf246c176ab463be30b80"
            "8da548081ac847b158e1264be25bb0910bbc92647108089415d45fab1b3d2604"
            "e8a8eff1ae4020cfa39936b66827b23f371b92200be90251e6d73c5f86de5fd4"
            "a950781933d79a28272b782a2ec313efdfcc0628f43d744c2dc2ff3dcb66999b"
            "50c7ca895b0c64791eeaa5f29499fb1c026f84ce5b5c72ba1083cddb5ce45434"
            "631665c333b60b11593fb253c5179a2c8db813782a004856a1653011e93fb6d8"
            "76c18366dd8683f53412c0c180f9c848592d593f8609ca736317d356e13e2bff"
            "3a9f59cd9aeb19cd482593d8c46128bb32423b37a9adfb482b99453fbe25a41b"
            "f6feb4aa0bef5ed24bf73c762978025482c13115e4015aac992e5613a3b5c2f6"
            "85b84795cb6e9b2656d8c88157e52c42f978d8634c43d06fea928f2822e465aa"
            "6576e9bf419384506cc3ce3c54ac1a6f67dc66f3b30191e698380bc999b05abc"
            "e19dc0c6dcc2dd001ec535ba18deb2df1a101023108318c75dc98611a09dc48a"
            "0acdec676fabdf222f07e026f059b672b56e5cbc8e1d21bbd867dd9272120546"
            "81d70ea737134cdfce93b6f82ae22423274e58a0821cc5502e2d0ab4585e94de"
            "6975be5e0b4efce51cd3e70c25a1fbbbd609d273ad5b0d59631c531f6a0a57b9",
    },
};

TString MakeXtsTestVectorPlaintext()
{
    TString data = TString::Uninitialized(512);
    for (size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<char>(i);
    }
    return data;
}

void ShouldEncryptDecryptBlock(const TString& key)
{
    ui64 blockIndex = 1234567;

    TString data = TString::TUninitialized(DefaultBlockSize);
    for (size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<char>(i);
    }

    TString eData = TString::Uninitialized(DefaultBlockSize);
    TString dData = TString::Uninitialized(DefaultBlockSize);

    auto dataRef = TBlockDataRef{data.data(), data.size()};
    auto eDataRef = TBlockDataRef{eData.data(), eData.size()};
    auto dDataRef = TBlockDataRef{dData.data(), dData.size()};

    auto encryptor = CreateAesXtsEncryptor(TEncryptionKey(key));

    auto err1 = encryptor->Encrypt(dataRef, eDataRef, blockIndex);
    UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err1.GetCode(), err1);
    UNIT_ASSERT(dDataRef.Size() == eDataRef.Size() && eData != data);

    auto err2 = encryptor->Decrypt(eDataRef, dDataRef, blockIndex);
    UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err2.GetCode(), err2);
    UNIT_ASSERT(dData == data);
}

////////////////////////////////////////////////////////////////////////////////

bool BlockFilledByZero(const TBlockDataRef& block)
{
    const char* ptr = block.Data();
    return (*ptr == 0) && memcmp(ptr, ptr + 1, block.Size() - 1) == 0;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TEncryptorTest)
{
    Y_UNIT_TEST(AesXtsEncryptorShouldEncryptDecryptBlock)
    {
        ui64 blockIndex = 1234567;

        TString data = TString::TUninitialized(DefaultBlockSize);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<char>(i);
        }

        TString eData = TString::Uninitialized(DefaultBlockSize);
        TString dData = TString::Uninitialized(DefaultBlockSize);

        auto dataRef = TBlockDataRef{ data.data(), data.size() };
        auto eDataRef = TBlockDataRef{ eData.data(), eData.size() };
        auto dDataRef = TBlockDataRef{ dData.data(), dData.size() };

        auto encryptor = CreateAesXtsEncryptor(DefaultEncryptionKey);

        auto err1 = encryptor->Encrypt(dataRef, eDataRef, blockIndex);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err1.GetCode(), err1);
        UNIT_ASSERT(dDataRef.Size() == eDataRef.Size() && eData != data);

        auto err2 = encryptor->Decrypt(eDataRef, dDataRef, blockIndex);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err2.GetCode(), err2);
        UNIT_ASSERT(dData == data);
    }

    Y_UNIT_TEST(AesXtsEncryptorShouldDecryptZeroBlock)
    {
        ui64 blockIndex = 1234567;

        auto eDataRef = TBlockDataRef::CreateZeroBlock(DefaultBlockSize);

        TString tmpData = TString::Uninitialized(DefaultBlockSize);
        auto dDataRef = TBlockDataRef{ tmpData.data(), tmpData.size() };

        auto encryptor = CreateAesXtsEncryptor(DefaultEncryptionKey);

        auto err = encryptor->Decrypt(eDataRef, dDataRef, blockIndex);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), err);
        UNIT_ASSERT(dDataRef.Size() == eDataRef.Size());
        UNIT_ASSERT(BlockFilledByZero(dDataRef));
    }

    Y_UNIT_TEST(AesXtsEncryptorShouldEncryptBlockUsingBlockIndex)
    {
        ui64 blockIndex1 = 1234567;
        ui64 blockIndex2 = 7654321;

        TString data = TString::TUninitialized(DefaultBlockSize);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<char>(i);
        }

        TString eData1 = TString::Uninitialized(DefaultBlockSize);
        TString eData2 = TString::Uninitialized(DefaultBlockSize);

        auto dataRef = TBlockDataRef{ data.data(), data.size() };
        auto eDataRef1 = TBlockDataRef{ eData1.data(), eData1.size() };
        auto eDataRef2 = TBlockDataRef{ eData2.data(), eData2.size() };

        auto encryptor = CreateAesXtsEncryptor(DefaultEncryptionKey);

        {
            auto err1 = encryptor->Encrypt(dataRef, eDataRef1, blockIndex1);
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err1.GetCode(), err1);
            auto err2 = encryptor->Encrypt(dataRef, eDataRef2, blockIndex2);
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err2.GetCode(), err2);
            UNIT_ASSERT(eData1 != eData2);
        }

        TString dData1 = TString::Uninitialized(DefaultBlockSize);
        TString dData2 = TString::Uninitialized(DefaultBlockSize);

        auto dDataRef1 = TBlockDataRef{ dData1.data(), dData1.size() };
        auto dDataRef2 = TBlockDataRef{ dData2.data(), dData2.size() };

        auto err1 = encryptor->Decrypt(eDataRef1, dDataRef1, blockIndex1);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err1.GetCode(), err1);
        UNIT_ASSERT(dData1 == data);

        auto err2 = encryptor->Decrypt(eDataRef2, dDataRef2, blockIndex2);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err2.GetCode(), err2);
        UNIT_ASSERT(dData2 == data);
    }

    Y_UNIT_TEST(AesXts256EncryptorShouldEncryptDecryptBlock)
    {
        ShouldEncryptDecryptBlock(DefaultEncryptionKey256);
    }

    Y_UNIT_TEST(AesXts256EncryptorShouldDecryptZeroBlock)
    {
        auto eDataRef = TBlockDataRef::CreateZeroBlock(DefaultBlockSize);

        TString tmpData = TString::Uninitialized(DefaultBlockSize);
        auto dDataRef = TBlockDataRef{tmpData.data(), tmpData.size()};

        auto encryptor = CreateAesXtsEncryptor(DefaultEncryptionKey256);

        auto err = encryptor->Decrypt(eDataRef, dDataRef, 1234567);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), err);
        UNIT_ASSERT(BlockFilledByZero(dDataRef));
    }

    Y_UNIT_TEST(AesXtsEncryptorShouldMatchIeee1619TestVectors)
    {
        const TString plaintext = MakeXtsTestVectorPlaintext();

        for (const auto& v: XtsTestVectors) {
            const TString key = HexDecode(v.Key1) + HexDecode(v.Key2);
            const TString expected = HexDecode(v.Ciphertext);
            UNIT_ASSERT_VALUES_EQUAL_C(
                plaintext.size(),
                expected.size(),
                v.Name);

            auto [encryptor, error] = TryCreateAesXtsEncryptor(key);
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), v.Name);

            TString ciphertext = TString::Uninitialized(plaintext.size());
            auto err = encryptor->Encrypt(
                TBlockDataRef{plaintext.data(), plaintext.size()},
                TBlockDataRef{ciphertext.data(), ciphertext.size()},
                v.DataUnitSequenceNumber);
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), v.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(
                HexEncode(expected),
                HexEncode(ciphertext),
                v.Name);

            TString decrypted = TString::Uninitialized(plaintext.size());
            err = encryptor->Decrypt(
                TBlockDataRef{ciphertext.data(), ciphertext.size()},
                TBlockDataRef{decrypted.data(), decrypted.size()},
                v.DataUnitSequenceNumber);
            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), v.Name);
            UNIT_ASSERT_C(plaintext == decrypted, v.Name);
        }
    }

    Y_UNIT_TEST(AesXtsEncryptorShouldSelectCipherByKeyLength)
    {
        // key128 is a prefix of key256: equal ciphertexts would mean the
        // second half of the 64-byte key is ignored.
        const TString key128 = DefaultEncryptionKey256.substr(0, 32);
        const TString key256 = DefaultEncryptionKey256;

        const TString plaintext = MakeXtsTestVectorPlaintext();
        TString c128 = TString::Uninitialized(plaintext.size());
        TString c256 = TString::Uninitialized(plaintext.size());

        auto e128 = CreateAesXtsEncryptor(key128);
        auto e256 = CreateAesXtsEncryptor(key256);

        auto src = TBlockDataRef{plaintext.data(), plaintext.size()};
        auto err = e128->Encrypt(src, {c128.data(), c128.size()}, 42);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), err);
        err = e256->Encrypt(src, {c256.data(), c256.size()}, 42);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), err);

        UNIT_ASSERT(c128 != c256);

        TString d = TString::Uninitialized(plaintext.size());
        err =
            e256->Decrypt({c128.data(), c128.size()}, {d.data(), d.size()}, 42);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err.GetCode(), err);
        UNIT_ASSERT(d != plaintext);
    }

    Y_UNIT_TEST(AesXtsEncryptorShouldRejectInvalidKeyLength)
    {
        for (size_t len: {0, 1, 16, 31, 33, 48, 63, 65, 128}) {
            auto [encryptor, error] =
                TryCreateAesXtsEncryptor(TString(len, 'x'));
            UNIT_ASSERT_VALUES_EQUAL_C(E_ARGUMENT, error.GetCode(), len);
            UNIT_ASSERT_C(!encryptor, len);

            UNIT_ASSERT_EXCEPTION(
                CreateAesXtsEncryptor(TString(len, 'x')),
                TServiceError);
        }
    }

    Y_UNIT_TEST(AesXts256EncryptorShouldRejectEqualKeyHalves)
    {
        const TString half = "0123456789abcdef0123456789ABCDEF";
        UNIT_ASSERT_VALUES_EQUAL(32, half.size());

        {
            auto [encryptor, error] = TryCreateAesXtsEncryptor(half + half);
            UNIT_ASSERT_VALUES_EQUAL_C(E_ARGUMENT, error.GetCode(), error);
            UNIT_ASSERT(!encryptor);
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "equal");
        }

        UNIT_ASSERT_EXCEPTION(
            CreateAesXtsEncryptor(half + half),
            TServiceError);

        // Halves that differ in a single bit are accepted.
        TString key = half + half;
        key.begin()[63] ^= 1;
        auto [encryptor, error] = TryCreateAesXtsEncryptor(key);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), error);
        UNIT_ASSERT(encryptor);

        // An all-zero 64-byte key has equal halves too.
        auto [e2, error2] = TryCreateAesXtsEncryptor(TString(64, '\0'));
        UNIT_ASSERT_VALUES_EQUAL_C(E_ARGUMENT, error2.GetCode(), error2);
    }

    Y_UNIT_TEST(CaesarEncryptorShouldEncryptDecryptBlock)
    {
        TString data = TString::TUninitialized(DefaultBlockSize);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<char>(i);
        }

        TString eData = TString::Uninitialized(DefaultBlockSize);
        TString dData = TString::Uninitialized(DefaultBlockSize);

        auto dataRef = TBlockDataRef{ data.data(), data.size() };
        auto eDataRef = TBlockDataRef{ eData.data(), eData.size() };
        auto dDataRef = TBlockDataRef{ dData.data(), dData.size() };

        auto blockIndex = 13;
        auto encryptor = CreateTestCaesarEncryptor(42);

        auto err1 = encryptor->Encrypt(dataRef, eDataRef, blockIndex);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err1.GetCode(), err1);
        UNIT_ASSERT(dDataRef.Size() == eDataRef.Size() && eData != data);

        auto err2 = encryptor->Decrypt(eDataRef, dDataRef, blockIndex);
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, err2.GetCode(), err2);
        UNIT_ASSERT(dData == data);
    }
}

}   // namespace NCloud::NBlockStore
