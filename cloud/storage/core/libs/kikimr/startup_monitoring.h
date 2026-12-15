#pragma once

#include <cloud/storage/core/libs/diagnostics/startup_monitoring.h>

#include <library/cpp/logger/log.h>

#include <util/generic/string.h>

namespace NKikimrConfig {
class TMonitoringConfig;
}

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

/**
 * Creates startup monitoring and starts its listener.
 * See IStartupMonitoring for details.
 *
 * Listener: plain HTTP only, without auth, like Kikimr's legacy /counters.
 * Actor-page auth, CORS and rate limiting begin at handover. Only the locally
 * configured port is used, because CMS config arrives later. No listener is
 * started if no port is configured, if HTTPS is configured (so the port never
 * serves plaintext in place of TLS), or if the bind fails.
 *
 * Failure to start the listener is not fatal: it is logged as a warning, and
 * the service starts as usual. Only the metrics reporting before handover is
 * lost; the counter still works and Kikimr serves it after handover.
 */
IStartupMonitoringPtr CreateStartupMonitoring(
    TLog log,
    const NKikimrConfig::TMonitoringConfig& config,
    const TString& service);

}   // namespace NCloud
