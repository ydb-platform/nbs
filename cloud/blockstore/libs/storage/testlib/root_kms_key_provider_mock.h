#pragma once

#include <cloud/blockstore/libs/encryption/public.h>

#include <util/generic/strbuf.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Fake encrypted DEKs per data key spec. GetKey returns 64 bytes for the
// AES-256-XTS one and 32 bytes otherwise.
constexpr TStringBuf RootKmsMockEncryptedDEKAes256 = "encrypted-DEK";
constexpr TStringBuf RootKmsMockEncryptedDEKAes256Xts =
    "encrypted-DEK-AES-256-XTS";

IRootKmsKeyProviderPtr CreateRootKmsKeyProviderMock();

}   // namespace NCloud::NBlockStore::NStorage
