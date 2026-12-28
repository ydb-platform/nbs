#include "encryption_key.h"

#include <cloud/storage/core/libs/endpoints/keyring/keyring.h>

#include <library/cpp/string_utils/base64/base64.h>

#include <util/generic/utility.h>
#include <util/string/builder.h>
#include <util/system/file.h>

#include <openssl/sha.h>

namespace NCloud::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString ComputeSHA384Hash(const TString& encryptionKey)
{
    SHA512_CTX ctx;
    SHA384_Init(&ctx);
    const ui8 version = 1;
    SHA384_Update(&ctx, &version, sizeof(version));
    ui32 keySize = encryptionKey.size();
    SHA384_Update(&ctx, &keySize, sizeof(keySize));
    SHA384_Update(&ctx, encryptionKey.data(), encryptionKey.size());

    TString hash;
    hash.resize(SHA384_DIGEST_LENGTH);
    SHA384_Final(reinterpret_cast<unsigned char*>(hash.Detach()), &ctx);
    return hash;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TEncryptionKey::TEncryptionKey(TString key)
    : Key(std::move(key))
{}

TEncryptionKey::~TEncryptionKey()
{
    SecureZero(Key.begin(), Key.size());
}

const TString& TEncryptionKey::GetKey() const
{
    return Key;
}

TString TEncryptionKey::GetHash() const
{
    return Base64Encode(ComputeSHA384Hash(Key));
}

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TEncryptionKey> ReadKeyFromKeyring(
    ui32 keyringId,
    ui32 expectedLen)
{
    using TResponse = TResultOrError<TEncryptionKey>;

    return SafeExecute<TResponse>([&] () -> TResponse {
        auto keyring = TKeyring::Create(keyringId);

        if (keyring.GetValueSize() != expectedLen) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "Key from keyring " << keyringId
                << " should has size " << expectedLen);
        }

        return TEncryptionKey(keyring.GetValue());
    });
}

TResultOrError<TEncryptionKey> ReadKeyFromFile(
    const TString& filePath,
    ui32 expectedLen)
{
    using TResponse = TResultOrError<TEncryptionKey>;

    return SafeExecute<TResponse>([&] () -> TResponse {
        TFile file(
            filePath,
            EOpenModeFlag::OpenExisting | EOpenModeFlag::RdOnly);

        if (file.GetLength() != expectedLen) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "Key file " << filePath.Quote()
                << " size " << file.GetLength() << " != " << expectedLen);
        }

        TString key = TString::TUninitialized(expectedLen);
        auto size = file.Read(key.begin(), expectedLen);
        if (size != expectedLen) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "Read " << size << " bytes from key file "
                << filePath.Quote() << ", expected " << expectedLen);
        }

        return TEncryptionKey(std::move(key));
    });
}

}   // namespace NCloud::NBlockStore
