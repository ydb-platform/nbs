#pragma once

#include <cloud/storage/core/libs/common/error.h>

#include <util/generic/string.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

// The cipher a generated data key is for.
enum class EDataKeyCipher
{
    AesXts128,   // 32-byte key: K1, K2 are 16 bytes each
    AesXts256,   // 64-byte key: K1, K2 are 32 bytes each
};

////////////////////////////////////////////////////////////////////////////////

class TEncryptionKey
{
private:
    TString Key;

public:
    TEncryptionKey(TString key = {});
    ~TEncryptionKey();

    TEncryptionKey(TEncryptionKey&&) noexcept = default;
    TEncryptionKey& operator=(TEncryptionKey&&) noexcept = default;

    TEncryptionKey(const TEncryptionKey&) = delete;
    TEncryptionKey& operator=(const TEncryptionKey&) = delete;

    const TString& GetKey() const;
    TString GetHash() const;
};

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TEncryptionKey> ReadKeyFromKeyring(
    ui32 keyringId,
    ui32 expectedLen);

TResultOrError<TEncryptionKey> ReadKeyFromFile(
    const TString& filePath,
    ui32 expectedLen);

}   // namespace NCloud
