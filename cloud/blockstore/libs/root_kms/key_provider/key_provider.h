#pragma once

#include <cloud/blockstore/libs/encryption/public.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/root_kms/iface/public.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

IRootKmsKeyProviderPtr CreateRootKmsKeyProvider(
    IRootKmsClientPtr client,
    TString keyId);

}   // namespace NCloud::NBlockStore
