#include "utils.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TEncryptionModelUtilsTest)
{
    Y_UNIT_TEST(ShouldConvertEncryptionModeToStringAndBack)
    {
        const std::pair<TString, NProto::EEncryptionMode> modes[] = {
            {"no", NProto::NO_ENCRYPTION},
            {"aes-xts", NProto::ENCRYPTION_AES_XTS},
            {"default", NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY},
            {"aes-256-xts", NProto::ENCRYPTION_AES_256_XTS},
            {"root-kms-aes-256",
             NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256},
        };

        for (const auto& [str, mode]: modes) {
            UNIT_ASSERT_EQUAL_C(mode, EncryptionModeFromString(str), str);
            UNIT_ASSERT_VALUES_EQUAL(str, EncryptionModeToString(mode));
        }

        UNIT_ASSERT_EXCEPTION(
            EncryptionModeFromString("aes-128-xts"),
            yexception);
        UNIT_ASSERT_EXCEPTION(
            EncryptionModeToString(static_cast<NProto::EEncryptionMode>(100)),
            yexception);
    }

    Y_UNIT_TEST(ShouldCreateEncryptionSpec)
    {
        {
            auto spec = CreateEncryptionSpec(
                NProto::ENCRYPTION_AES_256_XTS,
                "/path/to/key",
                {});
            UNIT_ASSERT_EQUAL(NProto::ENCRYPTION_AES_256_XTS, spec.GetMode());
            UNIT_ASSERT_VALUES_EQUAL(
                "/path/to/key",
                spec.GetKeyPath().GetFilePath());
        }

        {
            auto spec = CreateEncryptionSpec(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
                {},
                {});
            UNIT_ASSERT_EQUAL(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
                spec.GetMode());
            UNIT_ASSERT(!spec.HasKeyPath());
        }

        UNIT_ASSERT_EXCEPTION(
            CreateEncryptionSpec(
                NProto::ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
                "/path/to/key",
                {}),
            yexception);

        UNIT_ASSERT_EXCEPTION(
            CreateEncryptionSpec(NProto::ENCRYPTION_AES_256_XTS, {}, {}),
            yexception);
    }
}

}   // namespace NCloud::NBlockStore
