#include "startup_monitoring.h"

#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/monlib/dynamic_counters/page.h>
#include <library/cpp/monlib/service/monservice.h>

#include <contrib/ydb/core/protos/config.pb.h>

#include <util/generic/yexception.h>

namespace NCloud {

using namespace NMonitoring;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TListener final: public TMonService2
{
public:
    using TMonService2::TMonService2;

    ~TListener() override
    {
        // TMtHttpServer stops its workers after TMonService2 destroys its
        // page registry and auth provider. Stop them here while both are alive.
        try {
            Stop();
        } catch (...) {
            // Destroying the pages is unsafe if the workers failed to stop.
            Y_ABORT(
                "Cannot stop startup monitoring: %s",
                CurrentExceptionMessage().c_str());
        }
    }
};

THttpServerOptions MakeListenerOptions(
    const NKikimrConfig::TMonitoringConfig& config)
{
    auto options = TMonService2::HttpServerOptions(
        config.GetMonitoringPort(),
        config.GetMonitoringAddress(),
        config.GetMonitoringThreads());

    // Shutdown() closes the startup listener's sockets asynchronously.
    // Kikimr monitoring can try to bind the same port before they close and
    // get EADDRINUSE. Both listeners need SO_REUSEPORT to bind during this
    // overlap.
    options.EnableReusePort(true);

    // At handover, Shutdown() signals the listener to stop accepting new
    // connections and returns without waiting for active scrapes. Later,
    // Stop() waits for those scrapes to finish. Disable keep-alive so
    // connections close after each scrape, and time out stalled reads or
    // writes after two seconds. A scrape that keeps making progress can
    // still run longer and delay Stop().
    options.EnableKeepAlive(false).SetClientTimeout(TDuration::Seconds(2));
    return options;
}

std::unique_ptr<TListener> StartListener(
    const NKikimrConfig::TMonitoringConfig& config,
    const TDynamicCountersPtr& counters)
{
    auto listener = std::make_unique<TListener>(
        MakeListenerOptions(config),
        "Startup monitoring");

    // Serve the shared tree without auth, like Kikimr's legacy /counters.
    // Actor-page auth, CORS, and rate limiting begin at handover.
    auto page =
        MakeIntrusive<TDynamicCountersPage>("counters", "Counters", counters);
    page->SetUnknownGroupPolicy(EUnknownGroupPolicy::Ignore);
    listener->Register(std::move(page));

    listener->StartOrThrow();
    return listener;
}

////////////////////////////////////////////////////////////////////////////////

class TStartupMonitoring final: public IStartupMonitoring
{
private:
    const TLog Log;
    const TDynamicCountersPtr Counters = MakeIntrusive<TDynamicCounters>();
    const TDynamicCountersPtr BootstrapCounters;
    // Set to 1 during bootstrap and reset to 0 after Start() completes its work
    const TDynamicCounters::TCounterPtr StartupInProgress;

    // Null when monitoring is disabled or the listener failed to start.
    std::unique_ptr<TListener> Listener;

public:
    TStartupMonitoring(
            TLog log,
            const NKikimrConfig::TMonitoringConfig& config,
            const TString& service)
        : Log(std::move(log))
        , BootstrapCounters(Counters->GetSubgroup("counters", service)
                                ->GetSubgroup("component", "bootstrap"))
        , StartupInProgress(
              BootstrapCounters->GetCounter("StartupInProgress", false))
    {
        *StartupInProgress = 1;

        // CMS config arrives later. Use only a locally configured HTTP
        // endpoint.
        //
        // Metrics are currently scraped over plain HTTP, so the temporary
        // listener only supports HTTP. Skip it when monitoring is disabled or
        // configured for HTTPS so the port never serves plaintext in place of
        // TLS.
        if (!config.GetMonitoringPort() || config.GetMonitoringCertificate() ||
            config.GetMonitoringCertificateFile())
        {
            return;
        }

        try {
            // A failed start destroys the listener and releases any bound
            // sockets right away.
            Listener = StartListener(config, Counters);
        } catch (...) {
            STORAGE_WARN(
                "Cannot start startup monitoring: "
                << CurrentExceptionMessage());
        }
    }

    void Shutdown() override
    {
        if (Listener) {
            Listener->Shutdown();
        }
    }

    void Stop() override
    {
        if (Listener) {
            Listener.reset();
            STORAGE_INFO("Stopped StartupMonitoring");
        }
    }

    TDynamicCountersPtr GetCounters() const override
    {
        return Counters;
    }

    TDynamicCountersPtr GetBootstrapCounters() const override
    {
        return BootstrapCounters;
    }

    void MarkStartupComplete() override
    {
        *StartupInProgress = 0;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStartupMonitoringPtr CreateStartupMonitoring(
    TLog log,
    const NKikimrConfig::TMonitoringConfig& config,
    const TString& service)
{
    return std::make_shared<TStartupMonitoring>(
        std::move(log),
        config,
        service);
}

}   // namespace NCloud
