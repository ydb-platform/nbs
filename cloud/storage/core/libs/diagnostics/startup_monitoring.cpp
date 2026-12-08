#include "startup_monitoring.h"

#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <library/cpp/monlib/dynamic_counters/page.h>
#include <library/cpp/monlib/service/monservice.h>

#include <util/generic/yexception.h>

namespace NCloud {

using namespace NMonitoring;

struct TStartupMonitoring::TListener final: TMonService2
{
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

TStartupMonitoring::TStartupMonitoring(const TLog& log)
    : Log(log)
{}

TStartupMonitoring::~TStartupMonitoring() = default;

TDynamicCountersPtr TStartupMonitoring::Start(
    ui32 port,
    const TString& address,
    ui32 threads,
    const TString& service)
{
    auto counters = MakeIntrusive<TDynamicCounters>();
    // The gauge must also be available to actor monitoring when the early
    // listener is disabled or fails to bind.
    StartupInProgress = counters->GetSubgroup("counters", service)
                            ->GetSubgroup("component", "bootstrap")
                            ->GetCounter("StartupInProgress", false);
    *StartupInProgress = 1;
    if (!port) {
        return counters;
    }

    try {
        auto options = TMonService2::HttpServerOptions(port, address, threads);

        // At handover, Shutdown() signals the listener to stop accepting new
        // connections and returns without waiting for active scrapes. Later,
        // Stop() waits for those scrapes to finish. Disable keep-alive so
        // connections close after each scrape, and time out stalled reads or
        // writes after two seconds. A scrape that keeps making progress can
        // still run longer and delay Stop().
        options.EnableKeepAlive(false).SetClientTimeout(TDuration::Seconds(2));

        // Serve the shared tree without auth, like Kikimr's legacy /counters.
        // Actor-page auth, CORS, and rate limiting begin at handover.
        auto page = MakeIntrusive<TDynamicCountersPage>(
            "counters",
            "Counters",
            counters);
        page->SetUnknownGroupPolicy(EUnknownGroupPolicy::Ignore);

        auto listener =
            std::make_unique<TListener>(options, "Startup monitoring");
        listener->Register(std::move(page));
        listener->StartOrThrow();
        Listener = std::move(listener);
    } catch (...) {
        STORAGE_WARN(
            "Cannot start initialization monitoring: "
            << CurrentExceptionMessage());
    }
    return counters;
}

void TStartupMonitoring::MarkStartupComplete()
{
    if (StartupInProgress) {
        *StartupInProgress = 0;
    }
}

void TStartupMonitoring::Shutdown()
{
    if (Listener) {
        Listener->Shutdown();
    }
}

void TStartupMonitoring::Stop()
{
    if (Listener) {
        Listener.reset();
        STORAGE_INFO("Stopped StartupMonitoring");
    }
}

}   // namespace NCloud
