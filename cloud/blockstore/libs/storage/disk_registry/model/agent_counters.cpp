#include "agent_counters.h"

#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

TString MakeDeviceCountersKey(const TString& agentId, const TString& deviceName)
{
    return TStringBuilder() << agentId << ":" << deviceName;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TDeviceCounters::Register(
    NMonitoring::TDynamicCountersPtr counters)
{
    ReadCount.Register(counters, "ReadCount");
    ReadBytes.Register(counters, "ReadBytes");

    WriteCount.Register(counters, "WriteCount");
    WriteBytes.Register(counters, "WriteBytes");

    ZeroCount.Register(counters, "ZeroCount");
    ZeroBytes.Register(counters, "ZeroBytes");

    ErrorCount.Register(counters, "ErrorCount");
}

void TDeviceCounters::Publish(TInstant now)
{
    ReadCount.Publish(now);
    ReadBytes.Publish(now);

    WriteCount.Publish(now);
    WriteBytes.Publish(now);

    ZeroCount.Publish(now);
    ZeroBytes.Publish(now);

    ErrorCount.Publish(now);
}

void TDeviceCounters::Reset()
{
    ReadCount.Reset();
    ReadBytes.Reset();

    WriteCount.Reset();
    WriteBytes.Reset();

    ZeroCount.Reset();
    ZeroBytes.Reset();

    ErrorCount.Reset();
}

void TDeviceCounters::Update(const NProto::TDeviceStats& stats)
{
    ReadCount.Increment(stats.GetNumReadOps());
    ReadBytes.Increment(stats.GetBytesRead());

    WriteCount.Increment(stats.GetNumWriteOps());
    WriteBytes.Increment(stats.GetBytesWritten());

    ZeroCount.Increment(stats.GetNumZeroOps());
    ZeroBytes.Increment(stats.GetBytesZeroed());

    ErrorCount.Increment(stats.GetErrors());
}

void TDeviceCountersWithPercentiles::Register(
    NMonitoring::TDynamicCountersPtr counters)
{
    TDeviceCounters::Register(counters);

    const auto& names = GetDefaultPercentileNames();
    TimePercentileCounters.reserve(names.size());

    auto percentileGroup = counters->GetSubgroup("percentiles", "Time");

    for (auto& name: names) {
        TimePercentileCounters.emplace_back(percentileGroup->GetCounter(name));
    }
}

void TDeviceCountersWithPercentiles::Publish(TInstant now)
{
    TDeviceCounters::Publish(now);

    for (size_t i = 0; i != TimePercentiles.size(); ++i) {
        *TimePercentileCounters[i] = std::lround(TimePercentiles[i]);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TAgentCounters::TDeviceStateCounters::Register(
    const NMonitoring::TDynamicCountersPtr& group)
{
    DependentDisks = group->GetExpiringCounter("DependentDisks");
    AllocatedDevices = group->GetExpiringCounter("AllocatedDevices");
    AllocatedInWarning = group->GetExpiringCounter("AllocatedInWarning");
    AllocatedInError = group->GetExpiringCounter("AllocatedInError");
    BrokenDevices = group->GetExpiringCounter("BrokenDevices");
    KnownDevices = group->GetExpiringCounter("KnownDevices");
    UnknownDevices = group->GetExpiringCounter("UnknownDevices");
    FreeDevices = group->GetExpiringCounter("FreeDevices");
    DirtyDevices = group->GetExpiringCounter("DirtyDevices");
    ErasingDevices = group->GetExpiringCounter("ErasingDevices");
    SuspendedDevices = group->GetExpiringCounter("SuspendedDevices");
}

void TAgentCounters::TDeviceStateCounters::Set(
    const TDeviceCounterValues& values)
{
    DependentDisks->Set(static_cast<i64>(values.DependentDiskIds.size()));
    AllocatedDevices->Set(values.AllocatedDevices);
    AllocatedInWarning->Set(values.AllocatedInWarning);
    AllocatedInError->Set(values.AllocatedInError);
    BrokenDevices->Set(values.BrokenDevices);
    KnownDevices->Set(values.KnownDevices);
    UnknownDevices->Set(values.UnknownDevices);
    FreeDevices->Set(values.FreeDevices);
    DirtyDevices->Set(values.DirtyDevices);
    ErasingDevices->Set(values.ErasingDevices);
    SuspendedDevices->Set(values.SuspendedDevices);
}

////////////////////////////////////////////////////////////////////////////////

void TAgentCounters::Register(
    const NProto::TAgentConfig& agentConfig,
    NMonitoring::TDynamicCountersPtr counters)
{
    AgentGroup = counters->GetSubgroup("agent", agentConfig.GetAgentId());

    InitErrorsCount.Register(AgentGroup, "Errors/Init");
    TotalCounters.Register(AgentGroup);

    for (auto& deviceConfig: agentConfig.GetDevices()) {
        const auto& deviceName = deviceConfig.GetDeviceName();
        const auto key =
            MakeDeviceCountersKey(agentConfig.GetAgentId(), deviceName);

        DeviceCounters[key].Register(AgentGroup->GetSubgroup("device", key));
    }

    MeanTimeBetweenFailures = AgentGroup->GetCounter("MeanTimeBetweenFailures");
}

void TAgentCounters::SetDeviceStateCounters(
    const TString& agentId,
    const TCountersByPhysicalDeviceName& countersByPhysicalDeviceName,
    TPathAttachCounts paths,
    i64 allocatedOnDetachedCount)
{
    if (!AttachedCount) {
        TotalDeviceStateCounters.Register(AgentGroup);
        AttachedCount = AgentGroup->GetExpiringCounter("Attached");
        DetachedCount = AgentGroup->GetExpiringCounter("Detached");
        AllocatedOnDetachedCount =
            AgentGroup->GetExpiringCounter("AllocatedDevicesOnDetached");
    }

    AttachedCount->Set(paths.Attached);
    DetachedCount->Set(paths.Detached + paths.Attaching);
    AllocatedOnDetachedCount->Set(allocatedOnDetachedCount);

    TDeviceCounterValues total;
    for (const auto& [deviceName, deviceValues]: countersByPhysicalDeviceName) {
        auto [it, inserted] = DeviceStateCounters.try_emplace(deviceName);
        auto& [_, counters] = *it;
        if (inserted) {
            counters.Register(AgentGroup->GetSubgroup(
                "device",
                MakeDeviceCountersKey(agentId, deviceName)));
        }
        counters.Set(deviceValues);

        total.AllocatedDevices += deviceValues.AllocatedDevices;
        total.AllocatedInWarning += deviceValues.AllocatedInWarning;
        total.AllocatedInError += deviceValues.AllocatedInError;
        total.BrokenDevices += deviceValues.BrokenDevices;
        total.KnownDevices += deviceValues.KnownDevices;
        total.UnknownDevices += deviceValues.UnknownDevices;
        total.FreeDevices += deviceValues.FreeDevices;
        total.DirtyDevices += deviceValues.DirtyDevices;
        total.ErasingDevices += deviceValues.ErasingDevices;
        total.SuspendedDevices += deviceValues.SuspendedDevices;
        const auto& diskIds = deviceValues.DependentDiskIds;
        total.DependentDiskIds.insert(diskIds.begin(), diskIds.end());
    }
    TotalDeviceStateCounters.Set(total);

    for (auto it = DeviceStateCounters.begin();
         it != DeviceStateCounters.end();)
    {
        const auto& [deviceName, _] = *it;
        if (countersByPhysicalDeviceName.contains(deviceName)) {
            ++it;
            continue;
        }

        const auto key = MakeDeviceCountersKey(agentId, deviceName);
        if (!DeviceCounters.contains(key)) {
            AgentGroup->RemoveSubgroup("device", key);
        }
        DeviceStateCounters.erase(it++);
    }
}

void TAgentCounters::Update(
    const TString& agentId,
    const NProto::TAgentStats& stats,
    const NProto::TMeanTimeBetweenFailures& mtbf)
{
    InitErrorsCount.Set(stats.GetInitErrorsCount());

    TotalCounters.Reset();

    for (const auto& device: stats.GetDeviceStats()) {
        ResetDeviceStats(agentId, device);
    }

    for (const auto& device: stats.GetDeviceStats()) {
        UpdateDeviceStats(agentId, device);
    }

    MeanTimeBetweenFailures->Set(
        mtbf.GetBrokenCount()
        ? mtbf.GetWorkTime() / mtbf.GetBrokenCount()
        : 0);
}

void TAgentCounters::ResetDeviceStats(
    const TString& agentId,
    const NProto::TDeviceStats& stats)
{
    const auto key = MakeDeviceCountersKey(agentId, stats.GetDeviceName());

    auto it = DeviceCounters.find(key);

    if (it == DeviceCounters.end()) {
        return;
    }

    it->second.Reset();
}

void TAgentCounters::UpdateDeviceStats(
    const TString& agentId,
    const NProto::TDeviceStats& stats)
{
    const auto key = MakeDeviceCountersKey(agentId, stats.GetDeviceName());

    auto it = DeviceCounters.find(key);

    if (it == DeviceCounters.end()) {
        return;
    }

    auto& counters = it->second;
    counters.Update(stats);
    TotalCounters.Update(stats);

    TVector<TBucketInfo> buckets(stats.HistogramBucketsSize());

    for (size_t i = 0; i != buckets.size(); ++i) {
        const auto& src = stats.GetHistogramBuckets(i);
        buckets[i] = { src.GetValue(), src.GetCount() };
    }

    counters.TimePercentiles = CalculateWeightedPercentiles(
        buckets,
        GetDefaultPercentiles());
}

void TAgentCounters::Publish(TInstant now)
{
    InitErrorsCount.Publish(now);
    TotalCounters.Publish(now);

    for (auto& [_, counters]: DeviceCounters) {
        counters.Publish(now);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
