#pragma once

#include "public.h"

#include <cloud/blockstore/public/api/protos/encryption.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/encryption/encryption_key.h>

#include <util/generic/string.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 AesXts128KeyLength = 32;
constexpr ui32 AesXts256KeyLength = 64;

bool IsRootKmsMode(NProto::EEncryptionMode mode);

// 32 for AES-128-XTS modes, 64 for AES-256-XTS modes, 0 otherwise.
ui32 GetXtsKeyLength(NProto::EEncryptionMode mode);

// Throws TServiceError for modes that don't use Root KMS.
EDataKeyCipher GetDataKeyCipher(NProto::EEncryptionMode mode);

////////////////////////////////////////////////////////////////////////////////

struct IEncryptionKeyProvider
{
    using TResponse = TResultOrError<TEncryptionKey>;

    virtual ~IEncryptionKeyProvider() = default;

    virtual NThreading::TFuture<TResponse> GetKey(
        const NProto::TEncryptionSpec& encryptionSpec,
        const TString& diskId) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IKmsKeyProvider
{
    using TResponse = TResultOrError<TEncryptionKey>;

    virtual ~IKmsKeyProvider() = default;

    virtual NThreading::TFuture<TResponse> GetKey(
        const NProto::TKmsKey& kmsKey,
        const TString& diskId) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IRootKmsKeyProvider
{
    virtual ~IRootKmsKeyProvider() = default;

    virtual auto GetKey(const NProto::TKmsKey& kmsKey, const TString& diskId)
        -> NThreading::TFuture<TResultOrError<TEncryptionKey>> = 0;

    virtual auto GenerateDataEncryptionKey(
        const TString& diskId,
        EDataKeyCipher cipher)
        -> NThreading::TFuture<TResultOrError<NProto::TKmsKey>> = 0;
};

////////////////////////////////////////////////////////////////////////////////

IKmsKeyProviderPtr CreateKmsKeyProviderStub();
IRootKmsKeyProviderPtr CreateRootKmsKeyProviderStub();

IEncryptionKeyProviderPtr CreateEncryptionKeyProvider(
    IKmsKeyProviderPtr kmsKeyProvider,
    IRootKmsKeyProviderPtr rootKmsKeyProvider);

IEncryptionKeyProviderPtr CreateDefaultEncryptionKeyProvider();

}   // namespace NCloud::NBlockStore
