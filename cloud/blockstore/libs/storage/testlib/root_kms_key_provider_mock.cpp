#include "root_kms_key_provider_mock.h"

#include <cloud/blockstore/libs/encryption/encryption_key.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TRootKmsKeyProviderMock
    : IRootKmsKeyProvider
{
    auto GetKey(const NProto::TKmsKey& kmsKey, const TString& diskId)
        -> TFuture<TResultOrError<TEncryptionKey>> override
    {
        Y_UNUSED(diskId);

        if (kmsKey.GetEncryptedDEK() == RootKmsMockEncryptedDEKAes256Xts) {
            return MakeFuture<TResultOrError<TEncryptionKey>>(
                TEncryptionKey{"12345678901234567890123456789012345678901234567"
                               "89012345678901234"});
        }

        return MakeFuture<TResultOrError<TEncryptionKey>>(
            TEncryptionKey{"12345678901234567890123456789012"});
    }

    auto GenerateDataEncryptionKey(
        const TString& diskId,
        ERootKmsDataKeySpec keySpec)
        -> TFuture<TResultOrError<NProto::TKmsKey>> override
    {
        Y_UNUSED(diskId);

        NProto::TKmsKey key;
        key.SetKekId("nbs");
        switch (keySpec) {
            case ERootKmsDataKeySpec::Aes256:
                key.SetEncryptedDEK(TString(RootKmsMockEncryptedDEKAes256));
                break;
            case ERootKmsDataKeySpec::Aes256Xts:
                key.SetEncryptedDEK(TString(RootKmsMockEncryptedDEKAes256Xts));
                break;
        }
        return MakeFuture<TResultOrError<NProto::TKmsKey>>(key);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IRootKmsKeyProviderPtr CreateRootKmsKeyProviderMock()
{
    return std::make_shared<TRootKmsKeyProviderMock>();
}

}   // namespace NCloud::NBlockStore::NStorage
