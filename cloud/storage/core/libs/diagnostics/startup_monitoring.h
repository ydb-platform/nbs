#pragma once

#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/string.h>

#include <memory>

class TLog;

namespace NCloud {

class TStartupMonitoring
{
private:
    const TLog& Log;
    NMonitoring::TDynamicCounters::TCounterPtr StartupInProgress;

    struct TListener;
    std::unique_ptr<TListener> Listener;

public:
    explicit TStartupMonitoring(const TLog& log);
    ~TStartupMonitoring();

    // Serve /counters before registration. The actor system reuses the
    // returned counter tree so metric values survive the handover.
    // Pass port 0 to skip the listener when local settings require TLS.
    NMonitoring::TDynamicCountersPtr Start(
        ui32 port,
        const TString& address,
        ui32 threads,
        const TString& service);

    // Reset the startup gauge after bootstrap completes successfully.
    void MarkStartupComplete();

    // Close the listening sockets asynchronously so in-flight scrapes cannot
    // delay startup. Kikimr retries if it binds before the port is released.
    void Shutdown();

    // Join the startup listener's workers, including after a failed Init().
    void Stop();
};

}   // namespace NCloud
