#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/encryption/encryption_key.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/string.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

class TEncryptionKey;

struct TEncryptedDataKey
{
    TString KekId;
    TString Ciphertext;
};

////////////////////////////////////////////////////////////////////////////////

struct IRootKmsClient
    : public IStartable
{
    virtual auto Decrypt(const TString& keyId, const TString& ciphertext)
        -> NThreading::TFuture<TResultOrError<TEncryptionKey>> = 0;

    virtual auto GenerateDataEncryptionKey(
        const TString& keyId,
        EDataKeyCipher cipher)
        -> NThreading::TFuture<TResultOrError<TEncryptedDataKey>> = 0;
};

////////////////////////////////////////////////////////////////////////////////

IRootKmsClientPtr CreateRootKmsClientStub();

}   // namespace NCloud
