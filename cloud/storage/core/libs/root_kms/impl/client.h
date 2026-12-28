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

IRootKmsClientPtr CreateRootKmsClient(
    ILoggingServicePtr logging,
    TCreateRootKmsClientParams params);

}   // namespace NCloud
