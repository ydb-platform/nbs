#include "encryption_key.h"

#include "encryption_test.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestRootKmsKeyProvider final
    : IRootKmsKeyProvider
{
    const TString EncryptionKey;

    explicit TTestRootKmsKeyProvider(TString key)
        : EncryptionKey(std::move(key))
    {}

    auto GetKey(const NProto::TKmsKey& kmsKey, const TString& diskId)
        -> TFuture<TResultOrError<TEncryptionKey>> override
    {
        Y_UNUSED(kmsKey);
        Y_UNUSED(diskId);

        return MakeFuture(
            TResultOrError<TEncryptionKey>{TEncryptionKey{EncryptionKey}});
    }

    auto GenerateDataEncryptionKey(
        const TString& diskId,
        ERootKmsDataKeySpec keySpec)
        -> TFuture<TResultOrError<NProto::TKmsKey>> override
    {
        Y_UNUSED(diskId);
        Y_UNUSED(keySpec);
        return MakeFuture(
            TResultOrError<NProto::TKmsKey>{MakeError(E_NOT_IMPLEMENTED)});
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    IEncryptionKeyProviderPtr KeyProvider;

    void SetUp(NUnitTest::TTestContext& /*testContext*/) override
    {
        KeyProvider = CreateDefaultEncryptionKeyProvider();
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TEncryptionKeyTest)
{
    Y_UNIT_TEST_F(ShouldProvideEncryptionKey, TFixture)
    {
        TString encryptionKey = "01234567890123456789012345678901";

        TEncryptionKeyFile keyFile(encryptionKey);

        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_XTS);
        auto& keyPath = *spec.MutableKeyPath();
        keyPath.SetFilePath(keyFile.GetPath());

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(!HasError(keyOrError));
        UNIT_ASSERT_VALUES_EQUAL(
            encryptionKey,
            keyOrError.GetResult().GetKey());
    }

    Y_UNIT_TEST(ShouldProvideEncryptionKeyFromRootKMS)
    {
        const TString encryptionKey = "01234567890123456789012345678901";

        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY);
        auto& keyPath = *spec.MutableKeyPath();
        keyPath.MutableKmsKey()->SetKekId("nbs");
        keyPath.MutableKmsKey()->SetEncryptedDEK("42");

        auto keyProvider = CreateEncryptionKeyProvider(
            CreateKmsKeyProviderStub(),
            std::make_shared<TTestRootKmsKeyProvider>(encryptionKey));

        auto keyOrError = keyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(!HasError(keyOrError));
        UNIT_ASSERT_VALUES_EQUAL(
            encryptionKey,
            keyOrError.GetResult().GetKey());
    }

    Y_UNIT_TEST_F(ShouldProvide256BitEncryptionKey, TFixture)
    {
        const TString encryptionKey =
            "0123456789012345678901234567890123456789012345678901234567890123";

        TEncryptionKeyFile keyFile(encryptionKey);

        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_256_XTS);
        spec.MutableKeyPath()->SetFilePath(keyFile.GetPath());

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT_C(!HasError(keyOrError), keyOrError.GetError());
        UNIT_ASSERT_VALUES_EQUAL(
            encryptionKey,
            keyOrError.GetResult().GetKey());
    }

    Y_UNIT_TEST_F(ShouldCheckKeyLengthForEncryptionMode, TFixture)
    {
        const TString key128 = "01234567890123456789012345678901";
        const TString key256 = key128 + "abcdefghijabcdefghijabcdefghijab";

        struct TCase
        {
            NProto::EEncryptionMode Mode;
            const TString& Key;
            bool Ok;
        };

        const TCase cases[] = {
            {NProto::ENCRYPTION_AES_XTS, key128, true},
            {NProto::ENCRYPTION_AES_XTS, key256, false},
            {NProto::ENCRYPTION_AES_256_XTS, key256, true},
            {NProto::ENCRYPTION_AES_256_XTS, key128, false},
        };

        for (const auto& c: cases) {
            TEncryptionKeyFile keyFile(c.Key);

            NProto::TEncryptionSpec spec;
            spec.SetMode(c.Mode);
            spec.MutableKeyPath()->SetFilePath(keyFile.GetPath());

            auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                c.Ok,
                !HasError(keyOrError),
                static_cast<int>(c.Mode) << " " << c.Key.size());
            if (!c.Ok) {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_ARGUMENT,
                    keyOrError.GetError().GetCode());
            }
        }
    }

    Y_UNIT_TEST(ShouldCheckRootKmsKeyLengthForEncryptionMode)
    {
        const TString key128 = "01234567890123456789012345678901";
        const TString key256 = key128 + "abcdefghijabcdefghijabcdefghijab";

        struct TCase
        {
            NProto::EEncryptionMode Mode;
            const TString& Key;
            bool Ok;
        };

        const TCase cases[] = {
            {NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY, key128, true},
            {NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY, key256, false},
            {NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
             key256,
             true},
            {NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
             key128,
             false},
        };

        for (const auto& c: cases) {
            NProto::TEncryptionSpec spec;
            spec.SetMode(c.Mode);
            auto& kmsKey = *spec.MutableKeyPath()->MutableKmsKey();
            kmsKey.SetKekId("nbs");
            kmsKey.SetEncryptedDEK("42");

            auto keyProvider = CreateEncryptionKeyProvider(
                CreateKmsKeyProviderStub(),
                std::make_shared<TTestRootKmsKeyProvider>(c.Key));

            auto keyOrError = keyProvider->GetKey(spec, {}).ExtractValue();
            UNIT_ASSERT_VALUES_EQUAL_C(
                c.Ok,
                !HasError(keyOrError),
                static_cast<int>(c.Mode) << " " << c.Key.size());
            if (c.Ok) {
                UNIT_ASSERT_VALUES_EQUAL(
                    c.Key,
                    keyOrError.GetResult().GetKey());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(
                    E_INVALID_STATE,
                    keyOrError.GetError().GetCode());
            }
        }
    }

    Y_UNIT_TEST(ShouldMapEncryptionModeProperties)
    {
        UNIT_ASSERT(!IsRootKmsMode(NProto::NO_ENCRYPTION));
        UNIT_ASSERT(!IsRootKmsMode(NProto::ENCRYPTION_AES_XTS));
        UNIT_ASSERT(
            IsRootKmsMode(NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY));
        UNIT_ASSERT(!IsRootKmsMode(NProto::ENCRYPTION_AES_256_XTS));
        UNIT_ASSERT(IsRootKmsMode(
            NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256));

        UNIT_ASSERT_VALUES_EQUAL(0, GetXtsKeyLength(NProto::NO_ENCRYPTION));
        UNIT_ASSERT_VALUES_EQUAL(
            32,
            GetXtsKeyLength(NProto::ENCRYPTION_AES_XTS));
        UNIT_ASSERT_VALUES_EQUAL(
            32,
            GetXtsKeyLength(NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY));
        UNIT_ASSERT_VALUES_EQUAL(
            64,
            GetXtsKeyLength(NProto::ENCRYPTION_AES_256_XTS));
        UNIT_ASSERT_VALUES_EQUAL(
            64,
            GetXtsKeyLength(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256));
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            GetXtsKeyLength(static_cast<NProto::EEncryptionMode>(100)));

        UNIT_ASSERT(
            ERootKmsDataKeySpec::Aes256 ==
            GetRootKmsDataKeySpec(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY));
        UNIT_ASSERT(
            ERootKmsDataKeySpec::Aes256Xts ==
            GetRootKmsDataKeySpec(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256));
        UNIT_ASSERT_EXCEPTION(
            GetRootKmsDataKeySpec(NProto::ENCRYPTION_AES_256_XTS),
            TServiceError);
    }

    Y_UNIT_TEST_F(ShouldFailToProvideKeyIfKeyFileNotExist, TFixture)
    {
        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_XTS);
        auto& keyPath = *spec.MutableKeyPath();
        keyPath.SetFilePath("nonexistent_file");

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(HasError(keyOrError));
    }

    Y_UNIT_TEST_F(ShouldFailToProvideKeyIfKeyLengthIsInvalid, TFixture)
    {
        TEncryptionKeyFile keyFile("key_with_invalid_length");

        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_XTS);
        auto& keyPath = *spec.MutableKeyPath();
        keyPath.SetFilePath(keyFile.GetPath());

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(HasError(keyOrError));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            keyOrError.GetError().GetCode());
    }

    Y_UNIT_TEST_F(ShouldFailToProvideKeyIfKeyRingNotExist, TFixture)
    {
        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_XTS);
        auto& keyPath = *spec.MutableKeyPath();
        keyPath.SetKeyringId(-1);

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(HasError(keyOrError));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            keyOrError.GetError().GetCode());
    }

    Y_UNIT_TEST_F(ShouldFailToProvideKeyIfKeyPathIsEmpty, TFixture)
    {
        NProto::TEncryptionSpec spec;
        spec.SetMode(NProto::ENCRYPTION_AES_XTS);

        auto keyOrError = KeyProvider->GetKey(spec, {}).ExtractValue();
        UNIT_ASSERT(HasError(keyOrError));
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            keyOrError.GetError().GetCode());
    }
}

}   // namespace NCloud::NBlockStore
