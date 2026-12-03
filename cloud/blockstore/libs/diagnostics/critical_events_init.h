/*******************************************************************************

This file is intended for initialization only and must not be included in
critical event reporting to avoid potential PEERDIR cyclic dependencies.

*******************************************************************************/

#pragma once

#include "public.h"

#include <cloud/blockstore/config/diagnostics.pb.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// Enable GAUGE reporting for AppCriticalEvents, AppImpossibleEvents and
// DiskAgentCriticalEvents.
// Call before startup work to retain event counts until monitoring is ready.
void InitProcessCriticalEventsReporting();

void InitVolumeCriticalEventsReportingMode(
    NProto::EVolumeCriticalEventsReportingMode reportingMode);

// Initialize corresponding counters root.
// Repeated initialization with the same root is no-op.
void InitCriticalEventsCounter(NMonitoring::TDynamicCountersPtr counters);
void InitVolumeCriticalEventsCounter(NMonitoring::TDynamicCountersPtr counters);

// Create a handler for publishing process and volume critical events.
// Run only one stats updater for critical events per process. Multiple
// updaters can overwrite a published count with zero before monitoring
// reads it.
NCloud::IStatsHandlerPtr CreateCriticalEventsStatsHandler();

// Clear pending events and roots and restore default reporting for tests.
// Call without concurrent event reporting or initialization.
void ResetCriticalEventsReporting();

}   // namespace NCloud::NBlockStore
