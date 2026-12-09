#include "volume_balancer_state.h"

#include <cloud/blockstore/libs/diagnostics/volume_balancer_switch.h>
#include <cloud/blockstore/libs/diagnostics/volume_stats.h>

#include <cloud/storage/core/libs/common/media.h>
#include <cloud/storage/core/libs/throttling/helpers.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/system/hostname.h>

namespace NCloud::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TDuration MaxPullDelay = TDuration::Hours(24);

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TVolumeBalancerState::TSufferStatistics::TSufferStatistics(ui32 numSamples)
    : NumSamples(numSamples)
{}

void TVolumeBalancerState::TSufferStatistics::Add(ui32 sufferCount)
{
    Values.push(sufferCount);
    Sum += sufferCount;

    if (Values.size() > NumSamples) {
        Sum -= Values.front();
        Values.pop();
    }
}

void TVolumeBalancerState::TSufferStatistics::Reset()
{
    Sum = 0;
    Values.clear();
}

ui32 TVolumeBalancerState::TSufferStatistics::GetMeanValue() const
{
    return (Values.empty() || Values.size() != NumSamples) ? 0
                                                           : Sum / NumSamples;
}

TVolumeBalancerState::TVolumeInfo::TVolumeInfo(
    TDuration pullInterval,
    TInstant now,
    ui32 sufferStatsNumSamples)
    : BackoffDelayProvider(pullInterval, MaxPullDelay)
    , LastSuccessfulPull(now)
    , SufferStatistics(sufferStatsNumSamples)
{}

bool TVolumeBalancerState::TVolumeInfo::IsPreemptedByBalancer() const
{
    return !IsLocal &&
           PreemptionSource == NProto::EPreemptionSource::SOURCE_BALANCER;
}

TVolumeBalancerState::TVolumeBalancerState(
    TStorageConfigPtr storageConfig,
    TDiagnosticsConfigPtr diagnosticsConfig,
    IVolumeBalancerSwitchPtr volumeBalancerSwitch)
    : StorageConfig(std::move(storageConfig))
    , DiagnosticsConfig(std::move(diagnosticsConfig))
    , PullDelayResetTimespan(StorageConfig->GetInitialPullDelay())
    , VolumeBalancerSwitch(std::move(volumeBalancerSwitch))
{}

void TVolumeBalancerState::UpdateVolumeStats(
    TVector<NProto::TVolumeBalancerDiskStats> stats,
    const TPerfGuaranteesMap& perfMap,
    ui64 cpuLack,
    TInstant now)
{
    CpuLack = cpuLack;
    THashSet<TString> knownDisks;
    for (const auto& d: Volumes) {
        knownDisks.insert(d.first);
    }

    for (auto& v: stats) {
        knownDisks.erase(v.GetDiskId());
        UpdateVolumeInfo(std::move(v), perfMap, now);
    }

    for (const auto& d: knownDisks) {
        Volumes.erase(d);
    }

    SwitchToWarningIfNeeded();

    // Push the volume, if balancer is in ENABLE state and if the CPU is in
    // emergency state. Otherwise, pull the volume
    const bool pushVolume =
        Status == NPrivateProto::EBalancerOpStatus::ENABLE &&
        cpuLack >= StorageConfig->GetCpuLackThreshold();

    if (pushVolume) {
        VolumeToPull = {};
        UpdateVolumeToPush();
    } else {
        VolumeToPush = {};
        UpdateVolumeToPull(now);
    }
}

void TVolumeBalancerState::SetStatus(NPrivateProto::EBalancerOpStatus status)
{
    switch (status) {
        case NPrivateProto::EBalancerOpStatus::ENABLE:
        case NPrivateProto::EBalancerOpStatus::DISABLE:
        case NPrivateProto::EBalancerOpStatus::WARNING:
            Status = status;
            break;
        default:
            break;
    }
}

NPrivateProto::EBalancerOpStatus TVolumeBalancerState::GetStatus() const
{
    return Status;
}

void TVolumeBalancerState::SetVolumeInProgress(TString volume)
{
    VolumesInProgress.emplace(std::move(volume));
}

void TVolumeBalancerState::SetVolumeInProgressCompleted(const TString& volume)
{
    VolumesInProgress.erase(volume);
}

size_t TVolumeBalancerState::GetVolumesInProgressCount() const
{
    return VolumesInProgress.size();
}

TString TVolumeBalancerState::GetVolumeToPush() const
{
    return VolumeToPush;
}

TString TVolumeBalancerState::GetVolumeToPull() const
{
    return VolumeToPull;
}

////////////////////////////////////////////////////////////////////////////////

void TVolumeBalancerState::UpdateVolumeInfo(
    NProto::TVolumeBalancerDiskStats stat,
    const TPerfGuaranteesMap& perfMap,
    TInstant now)
{
    TVolumeInfo volumeInfo(
        StorageConfig->GetInitialPullDelay(),
        now,
        StorageConfig->GetVolumeBalancerWarningSampleCount());

    auto it = Volumes.emplace(stat.GetDiskId(), std::move(volumeInfo)).first;

    auto& info = it->second;
    info.PreemptionSource = stat.GetPreemptionSource();
    info.CloudId = std::move(*stat.MutableCloudId());
    info.FolderId = std::move(*stat.MutableFolderId());
    info.Host = std::move(*stat.MutableHost());
    info.MediaKind = stat.GetStorageMediaKind();
    info.BindingType = stat.GetBindingType();

    info.IsLocal = stat.GetIsLocal();
    if (info.IsLocal) {
        if (info.NextPullAttempt != TInstant{}) {
            info.NextPullAttempt = {};
            info.LastSuccessfulPull = now;   // Rough but ok
        }
        if (info.LastSuccessfulPull + PullDelayResetTimespan <= now) {
            info.BackoffDelayProvider.Reset();
        }
    } else if (!info.NextPullAttempt) {
        info.NextPullAttempt =
            now + info.BackoffDelayProvider.GetDelayAndIncrease();
    }

    if (auto perfIt = perfMap.find(it->first); perfIt != perfMap.end()) {
        info.SufferCount = perfIt->second;

        if (info.IsPreemptedByBalancer()) {
            info.SufferStatistics.Add(info.SufferCount);
        }
    }

    // Reset suffer statistics for local or manually preempted tablets
    if (!info.IsPreemptedByBalancer()) {
        info.SufferStatistics.Reset();
    }

    if (info.IsLocal) {
        info.Cost = CalculateCostPerIO(stat);
    } else {
        info.Cost = std::nullopt;
    }
}

void TVolumeBalancerState::SwitchToWarningIfNeeded()
{
    if (Status == NPrivateProto::EBalancerOpStatus::ENABLE &&
        StorageConfig->GetVolumeBalancerAutoWarningEnabled() &&
        HasSufferingPreemptedVolume())
    {
        Status = NPrivateProto::EBalancerOpStatus::WARNING;

        // Reset suffer statistics, otherwise the next UpdateVolumeStats after
        // SetStatus(ENABLE) switches back to WARNING immediately
        for (auto& v: Volumes) {
            v.second.SufferStatistics.Reset();
        }
    }
}

void TVolumeBalancerState::RenderLocalVolumes(TStringStream& out) const
{
    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Volume"; }
                    TABLEH() { out << "Preemption allowed"; }
                    TABLEH() { out << "Suffer Count"; }
                    TABLEH() { out << "IO Cost"; }
                }
            }
            for (const auto& [diskId, info]: Volumes) {
                if (info.IsLocal) {
                    TABLER() {
                        TABLED() { out << diskId; }
                        TABLED() {
                            const bool enabled =
                                IsVolumePreemptibleToPush(diskId, info);
                            out << (enabled ? "Yes" : "No");
                        }
                        TABLED() {
                            out << info.SufferCount;
                        }
                        TABLED() {
                            if (info.Cost.has_value()) {
                                out << info.Cost.value().GetValue();
                            } else {
                                out << "-";
                            }
                        }
                    }
                }
            }
        }
    }
}

void TVolumeBalancerState::RenderPreemptedVolumes(
    TStringStream& out,
    TInstant now) const
{
    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-bordered") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Volume"; }
                    TABLEH() { out << "Next pull delay timeout"; }
                    TABLEH() { out << "Estimated time to pull back"; }
                }
            }
            for (const auto& v: Volumes) {
                if (!v.second.IsLocal) {
                    auto cls = (v.second.NextPullAttempt <= now)
                        ? "success"
                        : "danger";
                    TABLER_CLASS(cls) {
                        TABLED() { out << v.first; }
                        TABLED() {
                            out << v.second.BackoffDelayProvider.GetDelay();
                        }
                        TABLED() { out << v.second.NextPullAttempt; }
                    }
                }
            }
        }
    }
}

void TVolumeBalancerState::RenderConfig(TStringStream& out) const
{
    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-condensed") {
            TABLEHEAD() {
                TABLER() {
                    TABLED() { out << "Volume preemption type"; }
                    TABLED() {
                        out << EVolumePreemptionType_Name(
                            StorageConfig->GetVolumePreemptionType());
                    }
                }
                TABLER() {
                    TABLED() { out << "CpuLackThreshold"; }
                    TABLED() { out << StorageConfig->GetCpuLackThreshold(); }
                }
                TABLER() {
                    TABLED() { out << "Initial pull delay"; }
                    TABLED() { out << StorageConfig->GetInitialPullDelay(); }
                }
            }
        }
    }
}

void TVolumeBalancerState::RenderState(TStringStream& out) const
{
    using EStatus = NPrivateProto::EBalancerOpStatus;
    constexpr std::array<EStatus, 3> statuses = {
        EStatus::ENABLE,
        EStatus::DISABLE,
        EStatus::WARNING};

    HTML(out) {
        TABLE_SORTABLE_CLASS("table table-condensed") {
            TABLEHEAD() {
                TABLER() {
                    TABLED() { out << "Status"; }
                    TABLED () {
                        out << "<form method='POST' class='form-inline'>"
                               "<input type='hidden' name='fromStatus' value='"
                            << EBalancerOpStatus_Name(Status)
                            << "'><select name='status' aria-label='Balancer "
                               "status' "
                               "class='form-control input-sm'>";
                        for (const auto status: statuses) {
                            out << "<option"
                                << (status == Status ? " selected" : "") << ">"
                                << EBalancerOpStatus_Name(status)
                                << "</option>";
                        }
                        out << "</select> <button type='submit' name='action' "
                               "value='setStatus' class='btn btn-primary "
                               "btn-sm'>"
                               "Apply</button></form>";
                    }
                }
                TABLER() {
                    TABLED() { out << "CPUs needed"; }
                    TABLED() { out << CpuLack; }
                }
            }
        }
    }
}

void TVolumeBalancerState::RenderHtml(TStringStream& out, TInstant now) const
{
    HTML(out) {
        TAG(TH3) { out << "State"; }
        RenderState(out);

        TAG(TH3) { out << "Config"; }
        RenderConfig(out);

        TAG(TH3) { out << "Local Volumes"; }
        RenderLocalVolumes(out);

        TAG(TH3) { out << "Preempted Volumes"; }
        RenderPreemptedVolumes(out, now);
    }
}

////////////////////////////////////////////////////////////////////////////////

bool TVolumeBalancerState::HasSufferingPreemptedVolume() const
{
    const ui32 threshold =
        StorageConfig->GetVolumeBalancerSufferCountThreshold();

    return AnyOf(
        Volumes,
        [threshold](const auto& v)
        {
            const auto& info = v.second;
            return threshold != 0 && info.IsPreemptedByBalancer() &&
                   info.SufferStatistics.GetMeanValue() >= threshold;
        });
}

void TVolumeBalancerState::UpdateVolumeToPush()
{
    VolumeToPush = {};
    if (SuppessPushBasedOnLoad()) {
        return;
    }

    const auto preemptionType = StorageConfig->GetVolumePreemptionType();
    const bool useIoCostOrdering =
        preemptionType == NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY ||
        preemptionType == NProto::PREEMPTION_MOVE_IO_COST_LEAST_HEAVY;

    const bool moveMostHeavy =
        preemptionType == NProto::PREEMPTION_MOVE_MOST_HEAVY ||
        preemptionType == NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY;

    ui64 bestValue = moveMostHeavy ? 0 : Max<ui64>();

    for (const auto& [diskId, info]: Volumes) {
        if (!IsVolumePreemptibleToPush(diskId, info)) {
            continue;
        }
        if (useIoCostOrdering && !info.Cost) {
            continue;
        }

        const ui64 currentValue =
            useIoCostOrdering ? info.Cost->GetValue() : info.SufferCount;

        const bool chooseCurrent =
            moveMostHeavy ? bestValue < currentValue : bestValue > currentValue;
        if (chooseCurrent) {
            bestValue = currentValue;
            VolumeToPush = diskId;
        }
    }
}

void TVolumeBalancerState::UpdateVolumeToPull(TInstant now)
{
    VolumeToPull = {};

    for (const auto& v: Volumes) {
        if (IsVolumePreemptibleToPull(v.first, v.second, now)) {
            VolumeToPull = v.first;
            return;
        }
    }
}

bool TVolumeBalancerState::IsPreemptionEnabled(
    const TString& diskId,
    const TVolumeInfo& volume) const
{
    const bool isFeatureEnabledForFolder =
        StorageConfig->IsBalancerFeatureEnabled(
            volume.CloudId,
            volume.FolderId,
            diskId);

    const bool configuredOn =
        isFeatureEnabledForFolder || StorageConfig->GetVolumeBalancerEnabled();

    return configuredOn && VolumeBalancerSwitch->IsBalancerEnabled();
}

bool TVolumeBalancerState::IsVolumePreemptibleToPush(
    const TString& diskId,
    const TVolumeInfo& volume) const
{
    // NProto::STORAGE_MEDIA_DEFAULT means that volume mounting
    // is still in progress and will change to something else
    // as soon as it completes.
    const bool isSuitableMediaKind =
        (volume.MediaKind != NProto::STORAGE_MEDIA_DEFAULT) &&
        !IsDiskRegistryMediaKind(volume.MediaKind);

    return Status == NPrivateProto::EBalancerOpStatus::ENABLE &&
           IsPreemptionEnabled(diskId, volume) && volume.IsLocal &&
           volume.BindingType != NProto::BINDING_REMOTE && isSuitableMediaKind &&
           !VolumesInProgress.contains(diskId);
}

bool TVolumeBalancerState::IsVolumePreemptibleToPull(
    const TString& diskId,
    const TVolumeInfo& volume,
    TInstant now) const
{
    const bool isPullEnabled =
        Status == NPrivateProto::EBalancerOpStatus::ENABLE ||
        Status == NPrivateProto::EBalancerOpStatus::WARNING;

    return isPullEnabled && IsPreemptionEnabled(diskId, volume) &&
           volume.IsPreemptedByBalancer() && volume.NextPullAttempt <= now &&
           !VolumesInProgress.contains(diskId);
}

std::optional<TDuration> TVolumeBalancerState::CalculateCostPerIO(
    const NProto::TVolumeBalancerDiskStats& stats) const
{
    const auto perfSettings =
        DiagnosticsConfig->GetBalancerYDBBasedPerfSettings();
    if (!perfSettings.Write.Iops || !perfSettings.Read.Iops) {
        // Unable to calculate cost: CostPerIO is undefined for 0 maxIops
        return std::nullopt;
    }

    const ui32 expectedParallelism =
        DiagnosticsConfig->GetExpectedIoParallelism();

    const TDuration writeCost =
        expectedParallelism * CostPerIO(
                                  perfSettings.Write.Iops,
                                  perfSettings.Write.Bandwidth,
                                  stats.GetWriteBlobBytes(),
                                  stats.GetWriteBlobCount());

    const TDuration readCost =
        expectedParallelism * CostPerIO(
                                  perfSettings.Read.Iops,
                                  perfSettings.Read.Bandwidth,
                                  stats.GetReadBlobBytes(),
                                  stats.GetReadBlobCount());
    return writeCost + readCost;
}

bool TVolumeBalancerState::SuppessPushBasedOnLoad() const
{
    if (!StorageConfig->GetVolumeBalancerSkipPushBasedOnLoad()) {
        return false;
    }

    ui64 locallyBoundLoad = 0;
    ui64 hiveManagedLoad = 0;

    for (const auto& [diskId, info]: Volumes) {
        if (!info.IsLocal || !info.Cost || VolumesInProgress.contains(diskId)) {
            continue;
        }
        switch (info.BindingType) {
            case NProto::EVolumeBinding::BINDING_LOCAL:
                locallyBoundLoad += info.Cost->GetValue();
                break;
            case NProto::EVolumeBinding::BINDING_REMOTE:
                hiveManagedLoad += info.Cost->GetValue();
                break;
            default:
                break;
        }
    }

    const ui64 total = locallyBoundLoad + hiveManagedLoad;
    if (total == 0) {
        return false;
    }

    const double value = 100 * static_cast<double>(locallyBoundLoad) /
                         static_cast<double>(total);
    return value < StorageConfig->GetVolumeBalancerMinLoadPercentage();
}
}   // namespace NCloud::NBlockStore::NStorage
