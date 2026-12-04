#pragma once

#include "public.h"

#include <cloud/blockstore/libs/storage/protos/disk.pb.h>

#include <cloud/storage/core/libs/diagnostics/solomon_counters.h>
#include <cloud/storage/core/libs/diagnostics/weighted_percentile.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TDeviceCounters
{
    TCumulativeCounter ReadCount;
    TCumulativeCounter ReadBytes;

    TCumulativeCounter WriteCount;
    TCumulativeCounter WriteBytes;

    TCumulativeCounter ZeroCount;
    TCumulativeCounter ZeroBytes;

    TCumulativeCounter ErrorCount;

    void Register(NMonitoring::TDynamicCountersPtr counters);
    void Publish(TInstant now);
    void Reset();
    void Update(const NProto::TDeviceStats& stats);
};

struct TDeviceCountersWithPercentiles: TDeviceCounters
{
    TVector<NMonitoring::TDynamicCounters::TCounterPtr> TimePercentileCounters;
    TVector<double> TimePercentiles;

    void Register(NMonitoring::TDynamicCountersPtr counters);
    void Publish(TInstant now);
};

////////////////////////////////////////////////////////////////////////////////

struct TDeviceCounterValues
{
    i64 AllocatedDevices = 0;
    i64 AllocatedInWarning = 0;
    i64 AllocatedInError = 0;
    i64 BrokenDevices = 0;
    i64 KnownDevices = 0;
    i64 UnknownDevices = 0;
    i64 FreeDevices = 0;
    i64 DirtyDevices = 0;
    i64 ErasingDevices = 0;
    i64 SuspendedDevices = 0;
    THashSet<TString> DependentDiskIds;
};

using TCountersByPhysicalDeviceName = THashMap<TString, TDeviceCounterValues>;

struct TPathAttachCounts
{
    i64 Attached = 0;
    i64 Attaching = 0;
    i64 Detached = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TAgentCounters
{
private:
    struct TDeviceStateCounters
    {
        NMonitoring::TDynamicCounters::TCounterPtr DependentDisks;
        NMonitoring::TDynamicCounters::TCounterPtr AllocatedDevices;
        NMonitoring::TDynamicCounters::TCounterPtr AllocatedInWarning;
        NMonitoring::TDynamicCounters::TCounterPtr AllocatedInError;
        NMonitoring::TDynamicCounters::TCounterPtr BrokenDevices;
        NMonitoring::TDynamicCounters::TCounterPtr KnownDevices;
        NMonitoring::TDynamicCounters::TCounterPtr UnknownDevices;
        NMonitoring::TDynamicCounters::TCounterPtr FreeDevices;
        NMonitoring::TDynamicCounters::TCounterPtr DirtyDevices;
        NMonitoring::TDynamicCounters::TCounterPtr ErasingDevices;
        NMonitoring::TDynamicCounters::TCounterPtr SuspendedDevices;

        void Register(const NMonitoring::TDynamicCountersPtr& group);
        void Set(const TDeviceCounterValues& values);
    };

    NMonitoring::TDynamicCountersPtr AgentGroup;
    TDeviceStateCounters TotalDeviceStateCounters;
    NMonitoring::TDynamicCounters::TCounterPtr AttachedCount;
    NMonitoring::TDynamicCounters::TCounterPtr DetachedCount;
    NMonitoring::TDynamicCounters::TCounterPtr AllocatedOnDetachedCount;
    THashMap<TString, TDeviceStateCounters> DeviceStateCounters;

public:
    TCumulativeCounter InitErrorsCount;

    TDeviceCounters TotalCounters;

    // AgentId:DeviceName -> Counters
    THashMap<TString, TDeviceCountersWithPercentiles> DeviceCounters;

    NMonitoring::TDynamicCounters::TCounterPtr MeanTimeBetweenFailures;

    void Register(
        const NProto::TAgentConfig& config,
        NMonitoring::TDynamicCountersPtr counters);

    void SetDeviceStateCounters(
        const TString& agentId,
        const TCountersByPhysicalDeviceName& countersByPhysicalDeviceName,
        TPathAttachCounts paths,
        i64 allocatedOnDetachedCount);

    void Update(
        const TString& agentId,
        const NProto::TAgentStats& stats,
        const NProto::TMeanTimeBetweenFailures& mtbf);
    void Publish(TInstant now);

private:
    void ResetDeviceStats(
        const TString& agentId,
        const NProto::TDeviceStats& stats);

    void UpdateDeviceStats(
        const TString& agentId,
        const NProto::TDeviceStats& stats);
};

}   // namespace NCloud::NBlockStore::NStorage
