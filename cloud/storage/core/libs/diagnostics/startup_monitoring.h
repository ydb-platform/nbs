#pragma once

#include "public.h"

#include <memory>

namespace NCloud {

/**
 * Temporary monitoring that serves only /counters before Kikimr monitoring
 * starts.
 *
 * Why: Kikimr monitoring starts with the actor system, after node registration
 * and any configuration fetch from CMS. If either operation stalls, the
 * metrics endpoint stays unavailable, scrapes fail, and the stall cannot be
 * seen from outside. Startup monitoring opens a temporary HTTP listener on the
 * Kikimr monitoring port before registration, so scrapers can read startup
 * counters while bootstrap waits for the node broker.
 *
 * Counters: startup monitoring registers StartupInProgress, a gauge at
 * counters=<service>/component=bootstrap/StartupInProgress.
 * It reports 1 from creation (before node registration) until
 * MarkStartupComplete() is called at the end of a successful Start(), then
 * reports 0. It stays 1 if startup fails or hangs.
 *
 * GetBootstrapCounters() returns that subgroup. Callers can register and
 * update their own counters in it.
 *
 * Handover: the counter tree from GetCounters() is passed to the actor system,
 * and Kikimr serves the same tree at its own /counters, so metric values
 * survive the handover.
 *
 * Usage, from the bootstrap thread:
 *   1. CreateStartupMonitoring() before node registration; the listener starts
 *      right away.
 *   2. Shutdown() right before the actor system starts. It closes the
 *      listening sockets asynchronously, so in-flight scrapes cannot delay
 *      startup. SO_REUSEPORT lets Kikimr bind while the startup listener is
 *      still closing. Kikimr retries if the bind fails.
 *   3. MarkStartupComplete() after Start() has done all its work.
 *   4. Stop() in bootstrap Stop(), including after a failed Init(). It joins
 *      the listener's workers and can wait for in-flight scrapes. The
 *      destructor stops the listener too.
 */
struct IStartupMonitoring
{
    virtual ~IStartupMonitoring() = default;

    // Stops accepting connections without waiting for active scrapes.
    virtual void Shutdown() = 0;

    // Waits for active scrapes and joins the listener's workers.
    virtual void Stop() = 0;

    // The counter tree that Kikimr reuses after handover.
    virtual NMonitoring::TDynamicCountersPtr GetCounters() const = 0;

    // The service's component=bootstrap subgroup.
    virtual NMonitoring::TDynamicCountersPtr GetBootstrapCounters() const = 0;

    // Sets StartupInProgress to 0.
    virtual void MarkStartupComplete() = 0;
};

using IStartupMonitoringPtr = std::shared_ptr<IStartupMonitoring>;

}   // namespace NCloud
