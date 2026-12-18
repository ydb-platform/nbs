#pragma once

#include <cloud/blockstore/libs/diagnostics/public.h>
#include <cloud/blockstore/libs/encryption/public.h>
#include <cloud/blockstore/libs/root_kms/iface/public.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TCreateRootKmsClientParams
{
    TString Address;
    TString RootCertsFile;
    TString CertChainFile;
    TString PrivateKeyFile;
    TDuration RequestTimeout;
};

// Reports ExpireTs of the client certificate if |monitoring| is set.
IRootKmsClientPtr CreateRootKmsClient(
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    TCreateRootKmsClientParams params);

}   // namespace NCloud::NBlockStore
