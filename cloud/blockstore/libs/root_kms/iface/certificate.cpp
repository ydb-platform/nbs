#include "certificate.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/grpc/tls_utils.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/datetime/base.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

void ReportRootKmsCertificateExpiration(
    TLog& Log,
    const IMonitoringServicePtr& monitoring,
    const TString& path,
    const TString& certChain)
{
    if (!path) {
        return;
    }

    auto notAfterTs = NTlsUtils::GetCertificateNotAfterTimestampSec(certChain);
    if (HasError(notAfterTs)) {
        STORAGE_WARN(
            "Unable to parse certificate notAfter date for "
            << path.Quote() << ": " << FormatError(notAfterTs.GetError()));
        return;
    }

    const auto notValidAfter = TInstant::Seconds(notAfterTs.GetResult());

    if (monitoring) {
        // The group of ICertificateWatcher, so one alert covers all
        // certificates. The subgroup keeps the value apart from the watcher's,
        // which follows the file, if both use the same path.
        *monitoring->GetCounters()
            ->GetSubgroup("counters", "blockstore")
            ->GetSubgroup("component", "certificates")
            ->GetSubgroup("path", path)
            ->GetSubgroup("client", "root_kms")
            ->GetCounter("ExpireTs", false) = notValidAfter.Seconds();
    }

    const auto priority =
        notValidAfter > TInstant::Now() ? TLOG_INFO : TLOG_WARNING;
    STORAGE_LOG(
        priority,
        "Client certificate " << path.Quote() << " is loaded"
        << ", expires at " << notValidAfter);
}

}   // namespace NCloud::NBlockStore
