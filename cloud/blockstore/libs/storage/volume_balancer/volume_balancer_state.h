#pragma once

#include "public.h"

#include <cloud/blockstore/libs/diagnostics/config.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/private/api/protos/balancer.pb.h>

#include <cloud/storage/core/libs/common/backoff_delay_provider.h>

#include <cloud/storage/core/libs/features/features_config.h>

#include <contrib/ydb/core/tablet/tablet_metrics.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/queue.h>
#include <util/generic/string.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

class TVolumeBalancerState
{
private:
    class TSufferStatistics
    {
    private:
        TQueue<ui32> Values;
        ui32 NumSamples = 0;
        ui32 Sum = 0;

    public:
        explicit TSufferStatistics(ui32 numSamples);

        void Add(ui32 sufferCount);
        void Reset();

        // Returns 0 if samples count is less than NumSamples
        [[nodiscard]] ui32 GetMeanValue() const;
    };

    struct TVolumeInfo
    {
        TString CloudId;
        TString FolderId;

        // Volumes managed by balancer on this node
        bool IsLocal = true;
        NProto::EPreemptionSource PreemptionSource = NProto::SOURCE_BALANCER;
        NProto::EStorageMediaKind MediaKind = NProto::STORAGE_MEDIA_DEFAULT;

        TString Host;

        TInstant NextPullAttempt;
        TBackoffDelayProvider BackoffDelayProvider;
        TInstant LastSuccessfulPull;

        ui32 SufferCount = 0;

        // Estimated time to process the reported load statistics with the
        // configured read/write IOPS and bandwidth
        std::optional<TDuration> Cost;

        TSufferStatistics SufferStatistics;

        TVolumeInfo(
            TDuration pullInterval,
            TInstant now,
            ui32 sufferStatsNumSamples);

        // Mounted here, but its tablet is kept off this node by preemption
        // (by the balancer, manually or at the initial mount).
        bool IsPreempted() const;
        bool IsPreemptedByBalancer() const;

        bool IsDelayedLocalMount() const;
    };

public:
    using TPerfGuaranteesMap = THashMap<TString, ui32>;

private:
    TStorageConfigPtr StorageConfig;
    const TDiagnosticsConfigPtr DiagnosticsConfig;

    std::optional<ui64> CpuLack;

    THashMap<TString, TVolumeInfo> Volumes;
    THashSet<TString> VolumesInProgress;

    TInstant LastStateChange;

    TString VolumeToPush;
    TString VolumeToPull;

    NPrivateProto::EBalancerOpStatus Status =
        NPrivateProto::EBalancerOpStatus::ENABLE;

    TDuration PullDelayResetTimespan;

    IVolumeBalancerSwitchPtr VolumeBalancerSwitch;
    bool PushSuppressedByLoad = false;

public:
    TVolumeBalancerState(
        TStorageConfigPtr storageConfig,
        TDiagnosticsConfigPtr diagnosticsConfig,
        IVolumeBalancerSwitchPtr volumeBalancerSwitch);

    TString GetVolumeToPush() const;
    TString GetVolumeToPull() const;

    bool IsPushSuppressed() const;

    void UpdateVolumeStats(
        TVector<NProto::TVolumeBalancerDiskStats> stats,
        const TPerfGuaranteesMap& perfMap,
        std::optional<ui64> cpuLack,
        TInstant now);

    void RenderHtml(TStringStream& out, TInstant now) const;

    void SetStatus(NPrivateProto::EBalancerOpStatus status);
    NPrivateProto::EBalancerOpStatus GetStatus() const;

    void SetVolumeInProgress(TString volume);
    void SetVolumeInProgressCompleted(const TString& volume);
    size_t GetVolumesInProgressCount() const;

private:
    void UpdateVolumeInfo(
        NProto::TVolumeBalancerDiskStats stat,
        const TPerfGuaranteesMap& perfMap,
        TInstant now);

    void SwitchToWarningIfNeeded();

    void RenderLocalVolumes(TStringStream& out) const;
    void RenderPreemptedVolumes(TStringStream& out, TInstant now) const;
    void RenderConfig(TStringStream& out) const;
    void RenderState(TStringStream& out) const;

    bool HasSufferingPreemptedVolume() const;

    void UpdateVolumeToPush();
    void UpdateVolumeToPull(TInstant now);

    bool IsPreemptionEnabled(
        const TString& diskId,
        const TVolumeInfo& volume) const;

    bool IsVolumePreemptibleToPush(
        const TString& diskId,
        const TVolumeInfo& volume) const;

    bool IsVolumePreemptibleToPull(
        const TString& diskId,
        const TVolumeInfo& volume,
        TInstant now) const;

    std::optional<TDuration> CalculateCostPerIO(
        const NProto::TVolumeBalancerDiskStats& stats) const;

    bool SuppressPushByLoad() const;
};

}   // namespace NCloud::NBlockStore::NStorage
