#pragma once

#include <memory>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

enum class ERootKmsDataKeySpec
{
    // 32-byte key for AES-128-XTS (Root KMS spec AES_256).
    Aes256,
    // 64-byte key for AES-256-XTS (Root KMS spec AES_256_XTS).
    Aes256Xts,
};

////////////////////////////////////////////////////////////////////////////////

struct IEncryptor;
using IEncryptorPtr = std::shared_ptr<IEncryptor>;

struct IEncryptionKeyProvider;
using IEncryptionKeyProviderPtr = std::shared_ptr<IEncryptionKeyProvider>;

struct IKmsKeyProvider;
using IKmsKeyProviderPtr = std::shared_ptr<IKmsKeyProvider>;

struct IRootKmsKeyProvider;
using IRootKmsKeyProviderPtr = std::shared_ptr<IRootKmsKeyProvider>;

struct IEncryptionClientFactory;
using IEncryptionClientFactoryPtr = std::shared_ptr<IEncryptionClientFactory>;

}   // namespace NCloud::NBlockStore
