#include <cloud/blockstore/libs/storage/testlib/test_env.h>
#include <cloud/blockstore/libs/storage/testlib/ut_helpers.h>

#include <cloud/blockstore/libs/storage/volume_balancer/volume_balancer_state.h>
#include <cloud/blockstore/libs/storage/volume_balancer/volume_balancer_ut_helpers.h>

#include <cloud/blockstore/libs/diagnostics/volume_balancer_switch.h>

#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/features/features_config.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DefaultCpuThreshold = 70;
constexpr ui64 CpuOverload = 80;
constexpr ui64 CpuUnderload = 10;
constexpr TDuration InitialPullDelay = TDuration::Minutes(1);

////////////////////////////////////////////////////////////////////////////////

TStorageConfigPtr CreateStorageConfig(
    NProto::EVolumePreemptionType type,
    bool volumeBalancerEnabled,
    ui32 cpuLackThreshold,
    NFeatures::TFeaturesConfigPtr featuresConfig,
    TDuration initialPullDelay = InitialPullDelay,
    NProto::TStorageServiceConfig storageConfig = {})
{
    storageConfig.SetVolumePreemptionType(type);
    storageConfig.SetVolumeBalancerEnabled(volumeBalancerEnabled);
    storageConfig.SetCpuLackThreshold(cpuLackThreshold);
    if (!featuresConfig) {
        NProto::TFeaturesConfig config;
        featuresConfig = std::make_shared<NFeatures::TFeaturesConfig>(config);
    }
    storageConfig.SetInitialPullDelay(initialPullDelay.MilliSeconds());

    return std::make_shared<TStorageConfig>(
        std::move(storageConfig),
        std::move(featuresConfig));
};

NFeatures::TFeaturesConfigPtr CreateFeatureConfig(
    const TString& featureName,
    const TVector<std::pair<TString, TString>>& list,
    bool blacklist)
{
    NProto::TFeaturesConfig config;
    if (featureName) {
        auto* feature = config.MutableFeatures()->Add();
        feature->SetName(featureName);
        if (blacklist) {
            for (const auto& c: list) {
                *feature->MutableBlacklist()->MutableCloudIds()->Add() = c.first;
                *feature->MutableBlacklist()->MutableFolderIds()->Add() = c.second;
            }
            // All but blacklisted
            feature->SetCloudProbability(1);
            feature->SetFolderProbability(1);
        } else {
            for (const auto& c: list) {
                *feature->MutableWhitelist()->MutableCloudIds()->Add() = c.first;
                *feature->MutableWhitelist()->MutableFolderIds()->Add() = c.second;
            }
            // None but whitelisted
            feature->SetCloudProbability(0);
            feature->SetFolderProbability(0);
        }
    }
    return std::make_shared<NFeatures::TFeaturesConfig>(config);
}

struct TVolumeStatsRecipe
{
    const TString DiskId = "";
    const TString CloudId = "";
    const TString FolderId = "";
    const bool IsLocal = true;
    const NProto::EPreemptionSource Source = NProto::SOURCE_BALANCER;
    const NProto::EStorageMediaKind Kind = NProto::STORAGE_MEDIA_SSD;
    const TVolumeLoadProfile LoadProfile = LoadZero;
    const ui32 SufferCount = 0;
};

NProto::TVolumeBalancerDiskStats CreateVolumeStats(
    const TVolumeStatsRecipe& recipe)
{
    NProto::TVolumeBalancerDiskStats stats;
    stats.SetDiskId(recipe.DiskId);
    stats.SetCloudId(recipe.CloudId);
    stats.SetFolderId(recipe.FolderId);
    stats.SetIsLocal(recipe.IsLocal);
    stats.SetPreemptionSource(recipe.Source);
    stats.SetStorageMediaKind(recipe.Kind);

    return stats;
}

IVolumeBalancerSwitchPtr CreateSwitch(bool enabled)
{
    auto volumeBalancerSwitch = CreateVolumeBalancerSwitch();
    if (enabled) {
        volumeBalancerSwitch->EnableVolumeBalancer();
    }
    return volumeBalancerSwitch;
}

class TVolumeBalancerStateTestEnv
{
public:
    TVolumeBalancerStateTestEnv(
        TStorageConfigPtr storageConfig,
        TDiagnosticsConfigPtr diagnosticsConfig,
        const TVector<TVolumeStatsRecipe>& volumes,
        IVolumeBalancerSwitchPtr volumeBalancerSwitch = CreateSwitch(true));

    void Push(const TString& diskId);
    void Pull(const TString& diskId);
    void SetVolumeInProgress(const TString& diskId);

    void Simulate(TDuration elapsed, ui64 cpuLack);
    void AddCounters(TDuration elapsed);

    TString GetVolumeToPush() const;
    TString GetVolumeToPull() const;
    bool IsPushSuppressed() const;

private:
    TVolumeBalancerState State;
    TVector<NProto::TVolumeBalancerDiskStats> VolumeStats;
    TVolumeBalancerState::TPerfGuaranteesMap VolumeSufferMap;
    THashMap<TString, TVolumeLoadProfile> LoadProfiles;
    TInstant Now;
};

TVolumeBalancerStateTestEnv::TVolumeBalancerStateTestEnv(
    TStorageConfigPtr storageConfig,
    TDiagnosticsConfigPtr diagnosticsConfig,
    const TVector<TVolumeStatsRecipe>& volumes,
    IVolumeBalancerSwitchPtr volumeBalancerSwitch)
    : State(
          std::move(storageConfig),
          std::move(diagnosticsConfig),
          std::move(volumeBalancerSwitch))
    , Now(TInstant::Zero())
{
    for (const auto& recipe: volumes) {
        VolumeStats.push_back(CreateVolumeStats(recipe));
        LoadProfiles[recipe.DiskId] = recipe.LoadProfile;
        VolumeSufferMap[recipe.DiskId] = recipe.SufferCount;
    }
    State.UpdateVolumeStats(VolumeStats, VolumeSufferMap, CpuUnderload, Now);
}

void TVolumeBalancerStateTestEnv::Push(const TString& diskId)
{
    for (auto& v: VolumeStats) {
        if (v.GetDiskId() == diskId) {
            UNIT_ASSERT_C(v.GetIsLocal(), "Attempt to push non-local volume");
            v.SetIsLocal(false);
            return;
        }
    }
    UNIT_FAIL("Unknown volume: " << diskId);
}

void TVolumeBalancerStateTestEnv::Pull(const TString& diskId)
{
    for (auto& v: VolumeStats) {
        if (v.GetDiskId() == diskId) {
            UNIT_ASSERT_C(!v.GetIsLocal(), "Attempt to pull local volume");
            v.SetIsLocal(true);
            return;
        }
    }
    UNIT_FAIL("Unknown volume: " << diskId);
}

void TVolumeBalancerStateTestEnv::SetVolumeInProgress(const TString& diskId)
{
    State.SetVolumeInProgress(diskId);
}

void TVolumeBalancerStateTestEnv::Simulate(TDuration elapsed, ui64 cpuLack)
{
    while (elapsed > TDuration::Zero()) {
        auto timeSinceLastStatsUpdate = TDuration::FromValue(
            Now.GetValue() % UpdateCountersInterval.GetValue());
        auto timeBeforeNextStatsUpdate =
            UpdateCountersInterval - timeSinceLastStatsUpdate;
        if (elapsed < timeBeforeNextStatsUpdate) {
            Now += elapsed;
            AddCounters(elapsed);
            break;
        }
        Now += timeBeforeNextStatsUpdate;
        elapsed -= timeBeforeNextStatsUpdate;
        AddCounters(timeBeforeNextStatsUpdate);
        State.UpdateVolumeStats(VolumeStats, VolumeSufferMap, cpuLack, Now);
        // The stats service resets the delta after each statistics request.
        for (auto& v: VolumeStats) {
            v.SetReadBlobCount(0);
            v.SetWriteBlobCount(0);
            v.SetReadBlobBytes(0);
            v.SetWriteBlobBytes(0);
        }
    }
}

void TVolumeBalancerStateTestEnv::AddCounters(const TDuration elapsed)
{
    for (auto& v: VolumeStats) {
        UNIT_ASSERT(LoadProfiles.contains(v.GetDiskId()));
        const auto& [readBlobIops, writeBlobIops, readBlobBW, writeBlobBW] =
            LoadProfiles[v.GetDiskId()];
        v.SetReadBlobCount(
            v.GetReadBlobCount() + readBlobIops * elapsed.SecondsFloat());
        v.SetWriteBlobCount(
            v.GetWriteBlobCount() + writeBlobIops * elapsed.SecondsFloat());
        v.SetReadBlobBytes(
            v.GetReadBlobBytes() + readBlobBW * elapsed.SecondsFloat());
        v.SetWriteBlobBytes(
            v.GetWriteBlobBytes() + writeBlobBW * elapsed.SecondsFloat());
    }
}

TString TVolumeBalancerStateTestEnv::GetVolumeToPush() const
{
    return State.GetVolumeToPush();
}

TString TVolumeBalancerStateTestEnv::GetVolumeToPull() const
{
    return State.GetVolumeToPull();
}

bool TVolumeBalancerStateTestEnv::IsPushSuppressed() const
{
    return State.IsPushSuppressed();
}

////////////////////////////////////////////////////////////////////////////////

TDuration WholeCyclesOver(const TDuration duration)
{
    return UpdateCountersInterval *
           ceil(
               duration.SecondsFloat() / UpdateCountersInterval.SecondsFloat());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeBalancerStateTest)
{
    static void TestSelectVolumeForPreemption(
        NProto::EVolumePreemptionType preemptionType,
        const TString& expectedDiskId)
    {
        TVolumeBalancerStateTestEnv testEnv(
            CreateStorageConfig(
                preemptionType,
                /*volumeBalancerEnabled=*/true,
                DefaultCpuThreshold,
                CreateFeatureConfig("Balancer", {}, true)),
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0", .LoadProfile = LoadHeavy, .SufferCount = 1},
                {.DiskId = "vol1", .LoadProfile = LoadLight, .SufferCount = 10},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL(expectedDiskId, testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldSelectHaviestVolumeForPreemption)
    {
        TestSelectVolumeForPreemption(
            NProto::PREEMPTION_MOVE_MOST_HEAVY,
            "vol1");
    }

    Y_UNIT_TEST(ShouldSelectHeaviestVolumeForPreemptionWithIoCostOrdering)
    {
        TestSelectVolumeForPreemption(
            NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY,
            "vol0");
    }

    Y_UNIT_TEST(ShouldSelectLightestVolumeForPreemption)
    {
        TestSelectVolumeForPreemption(
            NProto::PREEMPTION_MOVE_LEAST_HEAVY,
            "vol0");
    }

    Y_UNIT_TEST(ShouldSelectLightestVolumeForPreemptionWithIoCostOrdering)
    {
        TestSelectVolumeForPreemption(
            NProto::PREEMPTION_MOVE_IO_COST_LEAST_HEAVY,
            "vol1");
    }

    static void TestNotPreemptVolumeIfLoadIsBelowThreshold(
        NProto::EVolumePreemptionType preemptionType)
    {
        TVolumeBalancerStateTestEnv testEnv(
            CreateStorageConfig(
                preemptionType,
                /*volumeBalancerEnabled=*/true,
                DefaultCpuThreshold,
                CreateFeatureConfig("Balancer", {}, true)),
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0", .LoadProfile = LoadHeavy, .SufferCount = 10},
                {.DiskId = "vol1", .LoadProfile = LoadLight, .SufferCount = 1},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldNotPreemptVolumeIfLoadIsBelowThreshold)
    {
        TestNotPreemptVolumeIfLoadIsBelowThreshold(
            NProto::PREEMPTION_MOVE_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldNotPreemptVolumeIfLoadIsBelowThresholdWithIoCostOrdering)
    {
        TestNotPreemptVolumeIfLoadIsBelowThreshold(
            NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY);
    }

    static void TestReturnVolumeIfLoadIsBelowThreshold(
        NProto::EVolumePreemptionType preemptionType)
    {
        auto storageConfig = CreateStorageConfig(
            preemptionType,
            /*volumeBalancerEnabled=*/true,
            DefaultCpuThreshold,
            CreateFeatureConfig("Balancer", {}, true));

        TVolumeBalancerStateTestEnv testEnv(
            storageConfig,
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0", .LoadProfile = LoadHeavy, .SufferCount = 10},
                {.DiskId = "vol1", .LoadProfile = LoadLight, .SufferCount = 1},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        testEnv.Push("vol0");

        // vol0 registered as preempted, PullInterval set
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // vol0 should be nominated for pull at the first cycle after
        // InitialPullDelay has passed
        testEnv.Simulate(WholeCyclesOver(InitialPullDelay), CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldReturnVolumeIfLoadIsBelowThreshold)
    {
        TestReturnVolumeIfLoadIsBelowThreshold(
            NProto::PREEMPTION_MOVE_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldReturnVolumeIfLoadIsBelowThresholdWithIoCostOrdering)
    {
        TestReturnVolumeIfLoadIsBelowThreshold(
            NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldNotSelectVolumeFromBlacklistedCloud)
    {
        auto storageConfig = CreateStorageConfig(
            NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY,
            /*volumeBalancerEnabled=*/false,
            DefaultCpuThreshold,
            CreateFeatureConfig("Balancer", {{"cloudid1", "folderid1"}}, true));

        TVolumeBalancerStateTestEnv testEnv(
            storageConfig,
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0",
                 .CloudId = "cloudid1",
                 .FolderId = "folderid1",
                 .LoadProfile = LoadHeavy},
                {.DiskId = "vol1",
                 .CloudId = "cloudid2",
                 .FolderId = "folderid2",
                 .LoadProfile = LoadLight},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol1", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
    }

    static void TestReturnVolumeOnlyAfterPullDelay(
        NProto::EVolumePreemptionType preemptionType)
    {
        auto storageConfig = CreateStorageConfig(
            preemptionType,
            /*volumeBalancerEnabled=*/true,
            DefaultCpuThreshold,
            CreateFeatureConfig("Balancer", {}, true));

        TVolumeBalancerStateTestEnv testEnv(
            storageConfig,
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0", .LoadProfile = LoadHeavy, .SufferCount = 10},
                {.DiskId = "vol1", .LoadProfile = LoadLight, .SufferCount = 1},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        testEnv.Push("vol0");

        // vol0 registered as preempted, PullInterval set
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // no volume should be nominated for pull before InitialPullDelay
        // has passed
        for (int i = 1; i * UpdateCountersInterval < InitialPullDelay; ++i) {
            testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
        }

        // vol0 must be nominated for pull at the first cycle after
        // InitialPullDelay has passed
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldReturnVolumeOnlyAfterPullDelay)
    {
        TestReturnVolumeOnlyAfterPullDelay(NProto::PREEMPTION_MOVE_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldReturnVolumeOnlyAfterPullDelayWithIoCostOrdering)
    {
        TestReturnVolumeOnlyAfterPullDelay(
            NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY);
    }

    static void TestResetPullDelayAfterCooldown(
        NProto::EVolumePreemptionType preemptionType)
    {
        TVolumeBalancerStateTestEnv testEnv(
            CreateStorageConfig(
                preemptionType,
                /*volumeBalancerEnabled=*/true,
                DefaultCpuThreshold,
                CreateFeatureConfig("Balancer", {}, true)),
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "vol0", .LoadProfile = LoadHeavy, .SufferCount = 10},
                {.DiskId = "vol1", .LoadProfile = LoadLight, .SufferCount = 1},
            });

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        testEnv.Push("vol0");

        // vol0 registered as preempted, PullInterval set
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // no volume should be nominated for pull before InitialPullDelay
        // has passed
        for (int i = 1; i * UpdateCountersInterval < InitialPullDelay; ++i) {
            testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
        }

        // vol0 must be nominated for pull at the first cycle after
        // InitialPullDelay has passed
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPull());

        testEnv.Pull("vol0");

        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        testEnv.Push("vol0");

        // vol0 registered as preempted, PullInterval set
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // no volume should be nominated for pull before 2 * InitialPullDelay
        // has passed
        for (int i = 1; i * UpdateCountersInterval < 2 * InitialPullDelay; ++i)
        {
            testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
        }

        // vol0 must be nominated for pull at the first cycle after
        // 2 * InitialPullDelay has passed
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPull());

        testEnv.Pull("vol0");

        // Register the successful pull before starting the cooldown
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        // Idle for InitialPullDelay so pull delay for vol0 is reset
        testEnv.Simulate(WholeCyclesOver(InitialPullDelay), CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // Push again
        testEnv.Simulate(UpdateCountersInterval, CpuOverload);

        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        testEnv.Push("vol0");

        // vol0 registered as preempted, PullInterval set
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());

        // no volume should be nominated for pull before InitialPullDelay
        // has passed
        for (int i = 1; i * UpdateCountersInterval < InitialPullDelay; ++i) {
            testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPull());
        }

        // vol0 must be nominated for pull at the first cycle after
        // InitialPullDelay has passed
        testEnv.Simulate(UpdateCountersInterval, CpuUnderload);

        UNIT_ASSERT_VALUES_EQUAL("", testEnv.GetVolumeToPush());
        UNIT_ASSERT_VALUES_EQUAL("vol0", testEnv.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldResetPullDelayAfterCooldown)
    {
        TestResetPullDelayAfterCooldown(NProto::PREEMPTION_MOVE_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldResetPullDelayAfterCooldownWithIoCostOrdering)
    {
        TestResetPullDelayAfterCooldown(NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY);
    }

    Y_UNIT_TEST(ShouldNotReturnManuallyPreemptedVolume)
    {
        TVolumeBalancerState state(
            CreateStorageConfig(
                NProto::PREEMPTION_MOVE_MOST_HEAVY,
                /*volumeBalancerEnabled=*/true,
                70,
                CreateFeatureConfig("Balancer", {}, true)
            ),
            CreateDiagnosticsConfig(),
            CreateSwitch(true)
        );
        TInstant now = TInstant::Seconds(0);

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0"}),
                CreateVolumeStats({.DiskId = "vol1"})};

            TVolumeBalancerState::TPerfGuaranteesMap perfMap;
            perfMap["vol0"] = 10;
            perfMap["vol1"] = 1;

            state.UpdateVolumeStats(vols, std::move(perfMap), 80, now);

            UNIT_ASSERT(state.GetVolumeToPush() == "vol0");
            UNIT_ASSERT(!state.GetVolumeToPull());
        }

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats(
                    {.DiskId = "vol0",
                     .IsLocal = false,
                     .Source = NProto::SOURCE_MANUAL}),
                CreateVolumeStats({.DiskId = "vol1"})};

            TVolumeBalancerState::TPerfGuaranteesMap perfMap;
            perfMap["vol0"] = 10;
            perfMap["vol1"] = 1;

            // Register the preempted volume and start its pull delay
            state.UpdateVolumeStats(vols, perfMap, CpuUnderload, now);

            now += InitialPullDelay;
            state.UpdateVolumeStats(vols, perfMap, CpuUnderload, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());

            // Changing only the preemption source makes the volume eligible
            // for pull, since the delay has already elapsed
            vols[0].SetPreemptionSource(NProto::SOURCE_BALANCER);
            state.UpdateVolumeStats(vols, perfMap, CpuUnderload, now);

            UNIT_ASSERT_VALUES_EQUAL("", state.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("vol0", state.GetVolumeToPull());
        }
    }

    Y_UNIT_TEST(ShouldSelectLightestVolumeWhenEnabledWithPreemptionTypeNone)
    {
        TVolumeBalancerState state(
            CreateStorageConfig(
                NProto::PREEMPTION_NONE,
                /*volumeBalancerEnabled=*/true,
                DefaultCpuThreshold,
                /*featuresConfig=*/nullptr),
            CreateDiagnosticsConfig(),
            CreateSwitch(true));
        TInstant now = TInstant::Seconds(0);

        TVector<NProto::TVolumeBalancerDiskStats> vols{
            CreateVolumeStats({.DiskId = "vol0"}),
            CreateVolumeStats({.DiskId = "vol1"})};

        TVolumeBalancerState::TPerfGuaranteesMap perfMap;
        perfMap["vol0"] = 10;
        perfMap["vol1"] = 1;

        state.UpdateVolumeStats(vols, std::move(perfMap), 80, now);

        UNIT_ASSERT_VALUES_EQUAL("vol1", state.GetVolumeToPush());
        UNIT_ASSERT(!state.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldNotPreemptWhenVolumeBalancerSwitchIsDisabled)
    {
        auto storageConfig = CreateStorageConfig(
            NProto::PREEMPTION_MOVE_MOST_HEAVY,
            /*volumeBalancerEnabled=*/true,
            70,
            /*featuresConfig=*/nullptr);

        TVolumeBalancerState state(
            storageConfig,
            CreateDiagnosticsConfig(),
            CreateSwitch(false));
        TInstant now = TInstant::Seconds(0);

        TVolumeBalancerState::TPerfGuaranteesMap perfMap;
        perfMap["vol0"] = 10;
        perfMap["vol1"] = 1;

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0", .IsLocal = true}),
                CreateVolumeStats({.DiskId = "vol1", .IsLocal = true})};

            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
        }

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0", .IsLocal = false}),
                CreateVolumeStats({.DiskId = "vol1", .IsLocal = false})};

            state.UpdateVolumeStats(vols, perfMap, CpuUnderload, now);
            now += storageConfig->GetInitialPullDelay();
            state.UpdateVolumeStats(vols, perfMap, CpuUnderload, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
        }
    }

    Y_UNIT_TEST(ShouldNotMoveNonKikimrDisks)
    {
        TVector<NProto::EStorageMediaKind> kinds {
            NProto::STORAGE_MEDIA_SSD_NONREPLICATED,
            NProto::STORAGE_MEDIA_SSD_MIRROR2,
            NProto::STORAGE_MEDIA_SSD_LOCAL,
            NProto::STORAGE_MEDIA_SSD_MIRROR3
        };

        TVolumeBalancerState state(
            CreateStorageConfig(
                NProto::PREEMPTION_MOVE_MOST_HEAVY,
                /*volumeBalancerEnabled=*/true,
                70,
                CreateFeatureConfig("Balancer", {}, true)
            ),
            CreateDiagnosticsConfig(),
            CreateSwitch(true)
        );

        for (ui32 i = 0; i < kinds.size(); ++i) {
            TInstant now = TInstant::Seconds(0);

            TVector<NProto::TVolumeBalancerDiskStats> vols {
                CreateVolumeStats({.DiskId = "vol0", .IsLocal = true, .Kind = kinds[i]})
            };

            TVolumeBalancerState::TPerfGuaranteesMap perfMap;
            perfMap["vol0"] = 10;

            state.UpdateVolumeStats(vols, std::move(perfMap), 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
        }
    }

    Y_UNIT_TEST(ShouldOnlyPullVolumesInWarningState)
    {
        auto storageConfig = CreateStorageConfig(
            NProto::PREEMPTION_MOVE_MOST_HEAVY,
            /*volumeBalancerEnabled=*/true,
            70,
            /*featuresConfig=*/nullptr);

        TVolumeBalancerState state(
            storageConfig,
            CreateDiagnosticsConfig(),
            CreateSwitch(true));

        state.SetStatus(NPrivateProto::EBalancerOpStatus::WARNING);
        TInstant now = TInstant::Seconds(0);

        TVolumeBalancerState::TPerfGuaranteesMap perfMap;
        perfMap["vol0"] = 15;
        perfMap["vol1"] = 1;

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0"}),
                CreateVolumeStats({.DiskId = "vol1"})};

            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
        }

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0", .IsLocal = false}),
                CreateVolumeStats({.DiskId = "vol1"})};

            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());

            now += storageConfig->GetInitialPullDelay();
            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("vol0", state.GetVolumeToPull());
        }
        UNIT_ASSERT_VALUES_EQUAL(NPrivateProto::WARNING, state.GetStatus());
    }

    Y_UNIT_TEST(ShouldTurnIntoWarningStateIfPreemptedVolumeSuffers)
    {
        NProto::TStorageServiceConfig config;
        config.SetVolumeBalancerAutoWarningEnabled(true);
        config.SetVolumeBalancerWarningSampleCount(2);
        auto storageConfig = CreateStorageConfig(
            NProto::PREEMPTION_MOVE_MOST_HEAVY,
            /*volumeBalancerEnabled=*/true,
            70,
            /*featuresConfig=*/nullptr,
            InitialPullDelay,
            std::move(config));

        TVolumeBalancerState state(
            storageConfig,
            CreateDiagnosticsConfig(),
            CreateSwitch(true));
        TInstant now = TInstant::Seconds(0);

        TVolumeBalancerState::TPerfGuaranteesMap perfMap;
        perfMap["vol0"] = 15;
        perfMap["vol1"] = 1;

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0"}),
                CreateVolumeStats({.DiskId = "vol1"})};

            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT_VALUES_EQUAL("vol0", state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
            UNIT_ASSERT_VALUES_EQUAL(
                state.GetStatus(),
                NPrivateProto::EBalancerOpStatus::ENABLE);
        }

        {
            TVector<NProto::TVolumeBalancerDiskStats> vols{
                CreateVolumeStats({.DiskId = "vol0", .IsLocal = false}),
                CreateVolumeStats({.DiskId = "vol1"})};

            state.UpdateVolumeStats(vols, perfMap, 80, now);

            UNIT_ASSERT_VALUES_EQUAL("vol1", state.GetVolumeToPush());
            UNIT_ASSERT(!state.GetVolumeToPull());
            UNIT_ASSERT_VALUES_EQUAL(
                state.GetStatus(),
                NPrivateProto::EBalancerOpStatus::ENABLE);

            now += storageConfig->GetInitialPullDelay();
            state.UpdateVolumeStats(vols, std::move(perfMap), 80, now);

            UNIT_ASSERT(!state.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL("vol0", state.GetVolumeToPull());
            UNIT_ASSERT_VALUES_EQUAL(
                state.GetStatus(),
                NPrivateProto::EBalancerOpStatus::WARNING);
        }
    }

    Y_UNIT_TEST(ShouldSkipPushBasedOnLocallyBoundVolumeLoad)
    {
        const auto readLoad = [](ui64 iops)
        {
            return TVolumeLoadProfile{
                .ReadBlobIops = iops,
                .ReadBlobBW = iops * 4_KB};
        };
        const auto local = [&](ui64 readIops, const TString& diskId = "local")
        {
            return TVolumeStatsRecipe{
                .DiskId = diskId,
                .Source = NProto::SOURCE_NONE,
                .LoadProfile = readLoad(readIops),
                .SufferCount = 1};
        };
        const auto hive = [&](ui64 readIops)
        {
            return TVolumeStatsRecipe{
                .DiskId = "hive",
                .IsLocal = false,
                .Source = NProto::SOURCE_NONE,
                .LoadProfile = readLoad(readIops)};
        };
        const auto preempted = [&](ui64 readIops = 0)
        {
            return TVolumeStatsRecipe{
                .DiskId = "preempted",
                .IsLocal = false,
                .Source = NProto::SOURCE_BALANCER,
                .LoadProfile = readLoad(readIops)};
        };

        struct TCase
        {
            TString Name;
            TVector<TVolumeStatsRecipe> Volumes;
            TString ExpectedPush;
            TString ExpectedPull;
            bool ExpectedPushSuppressed = false;
            bool SkipPushBasedOnLoad = true;
            TString VolumeInProgress;
            NProto::EVolumePreemptionType PreemptionType =
                NProto::PREEMPTION_MOVE_MOST_HEAVY;
            ui64 CpuLack = CpuOverload;
        };

        constexpr ui32 MinLoadPercentage = 40;
        const TCase cases[] = {
            {.Name = "below threshold",
             .Volumes = {local(39), hive(61)},
             .ExpectedPushSuppressed = true},

            {.Name = "at threshold",
             .Volumes = {local(40), hive(60)},
             .ExpectedPush = "local"},

            {.Name = "above threshold",
             .Volumes = {local(41), hive(59)},
             .ExpectedPush = "local"},

            {.Name = "suppression disabled",
             .Volumes = {local(39), hive(61)},
             .ExpectedPush = "local",
             .SkipPushBasedOnLoad = false},

            {.Name = "no blob I/O",
             .Volumes = {local(0), hive(0)},
             .ExpectedPush = "local"},

            {.Name = "pending pull still contributes Hive-managed load",
             .Volumes = {local(39), preempted(61)},
             .ExpectedPushSuppressed = true,
             .VolumeInProgress = "preempted"},

            {.Name = "pending push still contributes locally bound load",
             .Volumes = {local(60, "releasing"), local(10), hive(30)},
             .ExpectedPush = "local",
             .VolumeInProgress = "releasing",
             .PreemptionType = NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY},

            {.Name = "only push candidate is in progress",
             .Volumes = {local(100)},
             .VolumeInProgress = "local"},

            {.Name = "heaviest tablet is managed by Hive",
             .Volumes = {local(35), local(25, "second-local"), hive(40)},
             .ExpectedPush = "local",
             .PreemptionType = NProto::PREEMPTION_MOVE_IO_COST_MOST_HEAVY},

            {.Name = "suppressed push with a volume due for pull",
             .Volumes = {local(39), hive(61), preempted()},
             .ExpectedPushSuppressed = true},

            {.Name = "volume due for pull after CPU load drops",
             .Volumes = {local(39), hive(61), preempted()},
             .ExpectedPull = "preempted",
             .CpuLack = CpuUnderload},

            {.Name = "preempted tablet placed back here counts as Hive load",
             .Volumes = {local(39), preempted(61)},
             .ExpectedPushSuppressed = true},

            {.Name = "push after the preempted tablet moves to another node",
             .Volumes = {local(39), preempted()},
             .ExpectedPush = "local"},
        };

        for (const auto& test: cases) {
            NProto::TStorageServiceConfig config;
            config.SetVolumeBalancerMinLoadPercentage(MinLoadPercentage);
            config.SetVolumeBalancerSkipPushBasedOnLoad(
                test.SkipPushBasedOnLoad);
            TVolumeBalancerStateTestEnv testEnv(
                CreateStorageConfig(
                    test.PreemptionType,
                    /*volumeBalancerEnabled=*/true,
                    DefaultCpuThreshold,
                    /*featuresConfig=*/nullptr,
                    InitialPullDelay,
                    std::move(config)),
                CreateDiagnosticsConfig(),
                test.Volumes);
            if (test.VolumeInProgress) {
                testEnv.SetVolumeInProgress(test.VolumeInProgress);
            }
            testEnv.Simulate(WholeCyclesOver(InitialPullDelay), test.CpuLack);

            UNIT_ASSERT_VALUES_EQUAL_C(
                test.ExpectedPush,
                testEnv.GetVolumeToPush(),
                test.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(
                test.ExpectedPull,
                testEnv.GetVolumeToPull(),
                test.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(
                test.ExpectedPushSuppressed,
                testEnv.IsPushSuppressed(),
                test.Name);
        }
    }

    static TVolumeBalancerStateTestEnv CreateCpuLackTestEnv(
        NProto::TStorageServiceConfig config)
    {
        return {
            CreateStorageConfig(
                NProto::PREEMPTION_MOVE_MOST_HEAVY,
                /*volumeBalancerEnabled=*/true,
                DefaultCpuThreshold,
                nullptr,
                UpdateCountersInterval,
                std::move(config)),
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "local", .SufferCount = 1},
                {.DiskId = "remote", .IsLocal = false},
            }};
    }

    static void TestCpuLackHysteresis(
        NProto::TStorageServiceConfig config,
        ui64 pullThreshold)
    {
        auto env = CreateCpuLackTestEnv(std::move(config));

        auto check = [&](ui64 cpuLack, const TString& push, const TString& pull)
        {
            env.Simulate(UpdateCountersInterval, cpuLack);
            UNIT_ASSERT_VALUES_EQUAL_C(push, env.GetVolumeToPush(), cpuLack);
            UNIT_ASSERT_VALUES_EQUAL_C(pull, env.GetVolumeToPull(), cpuLack);
        };

        check(DefaultCpuThreshold, "local", "");
        check(DefaultCpuThreshold - 1, "", "");
        check(pullThreshold, "", "");
        check(pullThreshold - 1, "", "remote");
        check(pullThreshold, "", "");
    }

    Y_UNIT_TEST(ShouldRespectDefaultCpuLackHysteresis)
    {
        TestCpuLackHysteresis({}, /*pullThreshold=*/20);
    }

    Y_UNIT_TEST(ShouldRespectCpuLackHysteresis)
    {
        NProto::TStorageServiceConfig config;
        config.SetCpuLackThresholdDelta(5);
        TestCpuLackHysteresis(std::move(config), /*pullThreshold=*/65);
    }

    Y_UNIT_TEST(ShouldHandleDeltaExceedingCpuLackThreshold)
    {
        for (ui32 delta: {71u, 100u}) {
            NProto::TStorageServiceConfig config;
            config.SetCpuLackThresholdDelta(delta);
            auto env = CreateCpuLackTestEnv(std::move(config));

            env.Simulate(UpdateCountersInterval, 0);
            UNIT_ASSERT(!env.GetVolumeToPush());
            UNIT_ASSERT_VALUES_EQUAL(env.GetVolumeToPull(), "remote");

            env.Simulate(UpdateCountersInterval, DefaultCpuThreshold);
            UNIT_ASSERT_VALUES_EQUAL("local", env.GetVolumeToPush());
        }
    }

    static TVolumeBalancerStateTestEnv CreateWaitingVolumeTestEnv(
        bool delayLocalMountOnStartup,
        bool volumeBalancerEnabled,
        IVolumeBalancerSwitchPtr volumeBalancerSwitch = CreateSwitch(true))
    {
        NProto::TStorageServiceConfig config;
        config.SetDelayLocalMountOnStartup(delayLocalMountOnStartup);

        return {
            CreateStorageConfig(
                NProto::PREEMPTION_NONE,
                volumeBalancerEnabled,
                DefaultCpuThreshold,
                nullptr,
                InitialPullDelay,
                std::move(config)),
            CreateDiagnosticsConfig(),
            {
                {.DiskId = "waiting",
                 .IsLocal = false,
                 .Source = NProto::SOURCE_INITIAL_MOUNT_WAITING_PULL},
                {.DiskId = "over-limit",
                 .IsLocal = false,
                 .Source = NProto::SOURCE_INITIAL_MOUNT},
            },
            std::move(volumeBalancerSwitch)};
    }

    Y_UNIT_TEST(ShouldPullWaitingVolumeAfterDelayWithBalancingDisabled)
    {
        auto env = CreateWaitingVolumeTestEnv(
            /*delayLocalMountOnStartup=*/true,
            /*volumeBalancerEnabled=*/false);

        env.Simulate(
            WholeCyclesOver(InitialPullDelay) - UpdateCountersInterval,
            CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("", env.GetVolumeToPull());

        env.Simulate(UpdateCountersInterval, CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("waiting", env.GetVolumeToPull());

        env.SetVolumeInProgress("waiting");
        env.Simulate(UpdateCountersInterval, CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("", env.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldPullWaitingVolumeOnlyAfterBalancerActivation)
    {
        auto volumeBalancerSwitch = CreateSwitch(false);
        auto env = CreateWaitingVolumeTestEnv(
            /*delayLocalMountOnStartup=*/true,
            /*volumeBalancerEnabled=*/true,
            volumeBalancerSwitch);

        env.Simulate(WholeCyclesOver(InitialPullDelay), CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("", env.GetVolumeToPull());

        volumeBalancerSwitch->EnableVolumeBalancer();
        env.Simulate(UpdateCountersInterval, CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("waiting", env.GetVolumeToPull());
    }

    Y_UNIT_TEST(ShouldSkipWaitingVolumeWhenDelayLocalMountOnStartupIsDisabled)
    {
        auto env = CreateWaitingVolumeTestEnv(
            /*delayLocalMountOnStartup=*/false,
            /*volumeBalancerEnabled=*/true);
        env.Simulate(WholeCyclesOver(InitialPullDelay), CpuUnderload);
        UNIT_ASSERT_VALUES_EQUAL("", env.GetVolumeToPull());
    }

}

}   // namespace NCloud::NBlockStore::NStorage
