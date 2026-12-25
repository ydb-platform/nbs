#pragma once

#include "public.h"

#include "encryption_key.h"

#include <cloud/storage/core/libs/common/block_data_ref.h>
#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct IEncryptor
{
    virtual ~IEncryptor() = default;

    virtual NProto::TError Encrypt(
        TBlockDataRef src,
        TBlockDataRef dst,
        ui64 blockIndex) = 0;

    virtual NProto::TError Decrypt(
        TBlockDataRef src,
        TBlockDataRef dst,
        ui64 blockIndex) = 0;
};

////////////////////////////////////////////////////////////////////////////////

// The key length picks the cipher: 32 bytes - AES-128-XTS, 64 bytes -
// AES-256-XTS with K1 = bytes [0, 32), K2 = bytes [32, 64), K1 != K2.
// Other lengths are rejected.
TResultOrError<IEncryptorPtr> TryCreateAesXtsEncryptor(TEncryptionKey key);

// Throws TServiceError instead of returning an error.
IEncryptorPtr CreateAesXtsEncryptor(TEncryptionKey key);

IEncryptorPtr CreateTestCaesarEncryptor(size_t shift);

}   // namespace NCloud::NBlockStore
