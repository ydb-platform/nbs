#pragma once

#include "public.h"

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <util/generic/string.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// For Root KMS clients that load the client certificate once: reports the
// expiration time of |certChain|, loaded from |path|, as ExpireTs. Call it
// from Start(): the monitoring service has no counters before that.
void ReportRootKmsCertificateExpiration(
    TLog& Log,
    const IMonitoringServicePtr& monitoring,
    const TString& path,
    const TString& certChain);

}   // namespace NCloud::NBlockStore
