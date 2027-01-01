#pragma once

#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/root_kms/iface/public.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

struct TCreateRootKmsClientParams
{
    TString Address;
    TString RootCertsFile;
    TString CertChainFile;
    TString PrivateKeyFile;
    TDuration RequestTimeout;
};

// Reports ExpireTs of the client certificate under counters=|countersGroupName|
// if |monitoring| is set.
IRootKmsClientPtr CreateRootKmsClient(
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    TString countersGroupName,
    TCreateRootKmsClientParams params);

}   // namespace NCloud
