#include "volume_actor.h"

#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_throttling_manager.h>
#include <cloud/blockstore/libs/storage/core/config.h>
#include <cloud/blockstore/libs/storage/model/volume_label.h>
#include <cloud/blockstore/libs/storage/volume/model/volume_throttling_policy.h>
#include <cloud/blockstore/libs/storage/volume/testlib/test_env.h>

#include <contrib/ydb/core/testlib/actors/test_runtime.h>
#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/maybe.h>

#include <utility>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NTestVolume;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString diskId = "vol0";
const TString cloudId = "cloud";
const TString folderId = "folder";
const TString otherDiskId = "vol1";

constexpr ui64 MaxBandwidth = 100;
constexpr ui64 MaxIops = 100;

////////////////////////////////////////////////////////////////////////////////

NProto::TVolumeThrottlingRule CreateSpecificDisksRule(
    const TVector<TString>& diskIds,
    double readBwCoef = 1.0,
    double writeBwCoef = 1.0)
{
    NProto::TVolumeThrottlingRule rule;
    for (const auto& id: diskIds) {
        rule.MutableDisks()->AddDiskIds(id);
    }
    rule.MutableCoefficients()->SetMaxReadBandwidth(readBwCoef);
    rule.MutableCoefficients()->SetMaxWriteBandwidth(writeBwCoef);
    return rule;
}

NProto::TVolumeThrottlingRule CreateFilterRule(
    const TVector<TString>& cloudIds,
    const TVector<TString>& folderIds,
    const TVector<NProto::EStorageMediaKind>& mediaKinds,
    double readBwCoef = 1.0,
    double writeBwCoef = 1.0)
{
    NProto::TVolumeThrottlingRule rule;
    auto* filter = rule.MutableFilter();
    for (const auto& id: cloudIds) {
        filter->AddCloudIds(id);
    }
    for (const auto& id: folderIds) {
        filter->AddFolderIds(id);
    }
    for (const auto& kind: mediaKinds) {
        filter->AddMediaKinds(kind);
    }
    rule.MutableCoefficients()->SetMaxReadBandwidth(readBwCoef);
    rule.MutableCoefficients()->SetMaxWriteBandwidth(writeBwCoef);
    return rule;
}

TVolumeClient CreateVolume(
    TTestActorRuntime& runtime,
    const TString& disk = diskId,
    NProto::EStorageMediaKind media = NProto::STORAGE_MEDIA_HDD,
    bool baseProfileThrottlingEnabled = true)
{
    TVolumeClient volume(runtime);
    volume.UpdateVolumeConfig(
        MaxBandwidth,                   // maxBandwidth
        MaxIops,                        // maxIops
        100,                            // burstPercentage
        100,                            // maxPostponedWeight
        baseProfileThrottlingEnabled,   // throttlingEnabled
        1,                              // version
        media,
        2048,       // block count per partition
        disk,       // diskId
        cloudId,    // cloudId
        folderId,   // folderId
        2,          // partitions count
        2           // blocksPerStripe
    );

    volume.WaitReady();

    auto stat = volume.StatVolume();
    const auto& v = stat->Record.GetVolume();
    UNIT_ASSERT_VALUES_EQUAL(disk, v.GetDiskId());
    UNIT_ASSERT_VALUES_EQUAL(folderId, v.GetFolderId());
    UNIT_ASSERT_VALUES_EQUAL(cloudId, v.GetCloudId());

    return volume;
}

////////////////////////////////////////////////////////////////////////////////

void SendThrottlingConfig(
    TVolumeClient& volume,
    ui32 version,
    const TVector<NProto::TVolumeThrottlingRule>& rules)
{
    auto config = std::make_shared<NProto::TVolumeThrottlingConfig>();
    config->SetVersion(version);
    for (const auto& rule: rules) {
        *config->AddRules() = rule;
    }

    auto notification = std::make_unique<
        TEvVolumeThrottlingManager::TEvVolumeThrottlingConfigNotification>();
    notification->Config = std::move(config);
    volume.SendToPipe(std::move(notification));
}

NProto::TVolumeVolatileThrottlingInfo GetVolatileThrottlingInfo(
    TVolumeClient& volume)
{
    return volume.StatVolume()->Record.GetVolatileThrottlingInfo();
}

// Update ownership and the volume configuration version, preserving the test
// volume's geometry and base performance profile.
void UpdateVolumeOwner(
    TVolumeClient& volume,
    const TString& cloud,
    const TString& folder,
    ui32 version)
{
    volume.UpdateVolumeConfig(
        MaxBandwidth,
        MaxIops,
        100,    // burstPercentage
        100,    // maxPostponedWeight
        true,   // throttlingEnabled
        version,
        NProto::STORAGE_MEDIA_HDD,
        2048,   // block count per partition
        diskId,
        cloud,
        folder,
        2,  // partitions count
        2   // blocksPerStripe
    );
}

// Check the accepted throttling version and effective read bandwidth.
void CheckThrottlingState(
    TVolumeClient& volume,
    ui32 version,
    ui64 readBandwidth)
{
    const auto info = GetVolatileThrottlingInfo(volume);
    UNIT_ASSERT_VALUES_EQUAL(version, info.GetVersion());
    UNIT_ASSERT_VALUES_EQUAL(
        readBandwidth,
        info.GetActualPerformanceProfile().GetMaxReadBandwidth());
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeActorUpdateThrottlingConfigTest)
{
    Y_UNIT_TEST(ShouldApplyNewConfig)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        double readBwCoef = 0.5;
        ui32 version = 1;
        // Send notification with version 1
        SendThrottlingConfig(
            volume,
            version,
            {CreateSpecificDisksRule({diskId}, readBwCoef)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify policy updated
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * readBwCoef,
            policy.GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(MaxBandwidth, policy.GetMaxWriteBandwidth());
    }

    void DoShouldReportThrottlingEnabledFromVolumeAndNodeConfig(
        NProto::EStorageMediaKind mediaKind,
        bool volumeEnabled,
        bool nodeEnabled)
    {
        // Give the other media type the opposite gate to check which
        // node setting controls this volume.
        const bool isSsd = mediaKind == NProto::STORAGE_MEDIA_SSD;

        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetThrottlingEnabled(isSsd ? !nodeEnabled : nodeEnabled);
        storageConfig.SetThrottlingEnabledSSD(
            isSsd ? nodeEnabled : !nodeEnabled);
        storageConfig.SetMaxThrottlerDelay(1);

        auto runtime = PrepareTestActorRuntime(storageConfig);
        auto volume = CreateVolume(*runtime, diskId, mediaKind, volumeEnabled);
        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);

        volume.AddClient(clientInfo);

        ui32 version = 0;
        for (const auto ruleEnabled:
             {TMaybe<bool>{}, TMaybe<bool>{false}, TMaybe<bool>{true}})
        {
            // Apply each flag state without changing the saved volume profile.
            auto rule = CreateSpecificDisksRule({diskId}, 0.5);
            if (ruleEnabled) {
                rule.MutableCoefficients()->SetThrottlingEnabled(*ruleEnabled);
            }
            SendThrottlingConfig(volume, ++version, {rule});

            // Check the effective flag, requested rule and scaled limits.
            const bool expectedEnabled =
                ruleEnabled.GetOrElse(volumeEnabled) && nodeEnabled;
            const auto response = volume.StatVolume();
            const auto& info = response->Record.GetVolatileThrottlingInfo();
            UNIT_ASSERT_VALUES_EQUAL(
                volumeEnabled,
                response->Record.GetVolume()
                    .GetPerformanceProfile()
                    .GetThrottlingEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                ruleEnabled.Defined(),
                info.GetAppliedRule().GetCoefficients().HasThrottlingEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                ruleEnabled.GetOrElse(false),
                info.GetAppliedRule().GetCoefficients().GetThrottlingEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                expectedEnabled,
                info.GetActualPerformanceProfile().GetThrottlingEnabled());
            UNIT_ASSERT_VALUES_EQUAL(
                MaxBandwidth / 2,
                info.GetActualPerformanceProfile().GetMaxReadBandwidth());

            // Exceed the delay limit to reject throttled reads immediately.
            // Complete the same read when throttling is disabled.
            volume.SendReadBlocksRequest(
                TBlockRange64::MakeOneBlock(0),
                clientInfo.GetClientId());
            const auto readResponse = volume.RecvReadBlocksResponse();
            UNIT_ASSERT_VALUES_EQUAL(
                expectedEnabled ? E_BS_THROTTLED : S_OK,
                readResponse->GetStatus());
        }
    }

    // Verify that StatVolume and I/O use the effective profile flag with node
    // permissions, inheriting the base flag when the rule omits it.
    Y_UNIT_TEST(ShouldReportThrottlingEnabledFromVolumeAndNodeConfig)
    {
        for (const auto mediaKind:
             {NProto::STORAGE_MEDIA_HDD, NProto::STORAGE_MEDIA_SSD})
        {
            for (const auto& [volumeEnabled, nodeEnabled]:
                 {std::pair{true, true},
                  std::pair{true, false},
                  std::pair{false, true},
                  std::pair{false, false}})
            {
                DoShouldReportThrottlingEnabledFromVolumeAndNodeConfig(
                    mediaKind,
                    volumeEnabled,
                    nodeEnabled);
            }
        }
    }

    // Check that changing CloudId or FolderId lets a repeated configuration
    // select a new rule or remove the old one without accepting older versions.
    Y_UNIT_TEST(ShouldReselectThrottlingRuleAfterOwnerChange)
    {
        for (const auto& [changeCloudId, matchNewOwner]: {
                 std::pair{true, true},
                 std::pair{false, true},
                 std::pair{true, false},
                 std::pair{false, false}})
        {
            // Accept rules for the current owner and optionally for the new one.
            auto runtime = PrepareTestActorRuntime();
            TVolumeClient volume = CreateVolume(*runtime);
            const TString newCloudId = changeCloudId ? "other-cloud" : cloudId;
            const TString newFolderId = changeCloudId ? folderId : "other-folder";
            const ui32 version = 5;
            TVector<NProto::TVolumeThrottlingRule> rules = {
                CreateFilterRule({cloudId}, {folderId}, {}, 0.5)};
            if (matchNewOwner) {
                rules.push_back(
                    CreateFilterRule({newCloudId}, {newFolderId}, {}, 0.25));
            }
            SendThrottlingConfig(volume, version, rules);
            CheckThrottlingState(volume, version, MaxBandwidth * 0.5);

            // Change one owner identifier without publishing a new configuration.
            UpdateVolumeOwner(volume, newCloudId, newFolderId, 2);
            const auto stat = volume.StatVolume();
            UNIT_ASSERT_VALUES_EQUAL(
                newCloudId,
                stat->Record.GetVolume().GetCloudId());
            UNIT_ASSERT_VALUES_EQUAL(
                newFolderId,
                stat->Record.GetVolume().GetFolderId());

            // Reject older and invalid updates without losing the pending retry.
            SendThrottlingConfig(
                volume,
                version - 1,
                {CreateSpecificDisksRule({diskId}, 0.75)});
            CheckThrottlingState(volume, version, MaxBandwidth * 0.5);
            SendThrottlingConfig(
                volume,
                version + 1,
                {CreateSpecificDisksRule({diskId}, 2)});
            CheckThrottlingState(volume, version, MaxBandwidth * 0.5);

            // Re-evaluate the accepted version using the updated owner identifiers.
            SendThrottlingConfig(volume, version, rules);
            const ui64 expectedBandwidth =
                matchNewOwner ? MaxBandwidth * 0.25 : MaxBandwidth;
            CheckThrottlingState(volume, version, expectedBandwidth);

            // Stop accepting the same version after the rule has been selected.
            SendThrottlingConfig(
                volume,
                version,
                {CreateSpecificDisksRule({diskId}, 0.75)});
            CheckThrottlingState(volume, version, expectedBandwidth);
        }
    }

    // Check that metadata updates with unchanged owner identifiers do not allow
    // a repeated configuration to replace the accepted rules.
    Y_UNIT_TEST(ShouldIgnoreRepeatedThrottlingConfigForUnchangedOwner)
    {
        // Apply a rule and update only the volume configuration version.
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);
        const ui32 version = 5;
        SendThrottlingConfig(
            volume,
            version,
            {CreateSpecificDisksRule({diskId}, 0.5)});
        CheckThrottlingState(volume, version, MaxBandwidth * 0.5);
        UpdateVolumeOwner(volume, cloudId, folderId, 2);

        // Reject a changed payload with the already accepted version.
        SendThrottlingConfig(
            volume,
            version,
            {CreateSpecificDisksRule({diskId}, 0.25)});
        CheckThrottlingState(volume, version, MaxBandwidth * 0.5);
    }

    // Check that a logical disk rule applies to a disk copy.
    Y_UNIT_TEST(ShouldApplyLogicalDiskRuleToDiskCopy)
    {
        // Create a volume with the physical copy identifier.
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume =
            CreateVolume(*runtime, GetSecondaryDiskId(diskId));

        // Deliver a rule addressed to the logical disk identifier.
        const double coef = 0.5;
        SendThrottlingConfig(
            volume,
            1,
            {CreateSpecificDisksRule({diskId}, coef)});

        // Check that the accepted rule reduces the copy's effective bandwidth.
        const auto info = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(1, info.GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * coef,
            info.GetActualPerformanceProfile().GetMaxReadBandwidth());
    }

    Y_UNIT_TEST(ShouldIgnoreOldConfig)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        // Set initial version 5
        double readBwCoef = 0.5;
        ui32 version = 5;
        SendThrottlingConfig(
            volume,
            version,
            {CreateSpecificDisksRule({diskId}, readBwCoef)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Send older version 3
        SendThrottlingConfig(
            volume,
            3,
            {CreateSpecificDisksRule({diskId}, 0.3)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify policy unchanged (still 0.5 coefficient)
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * readBwCoef,
            policy.GetMaxReadBandwidth());
    }

    Y_UNIT_TEST(ShouldResetOnEmptyConfig)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        {
            // Set initial coefficient
            ui32 version = 1;
            double readBwCoef = 0.5;
            SendThrottlingConfig(
                volume,
                version,
                {CreateSpecificDisksRule({diskId}, readBwCoef)});
            runtime->DispatchEvents({}, TDuration::Seconds(1));

            // Verify policy updated
            const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
            UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

            const auto& policy = throttlingInfo.GetActualPerformanceProfile();
            UNIT_ASSERT_VALUES_EQUAL(
                MaxBandwidth * readBwCoef,
                policy.GetMaxReadBandwidth());
        }

        {
            // Reset with empty config
            ui32 version = 2;
            SendThrottlingConfig(volume, version, {});
            runtime->DispatchEvents({}, TDuration::Seconds(1));

            // Verify policy reset to defaults
            const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
            UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

            const auto& policy = throttlingInfo.GetActualPerformanceProfile();
            UNIT_ASSERT_VALUES_EQUAL(
                MaxBandwidth,
                policy.GetMaxReadBandwidth());
        }
    }

    Y_UNIT_TEST(ShouldPrioritizeSpecificDiskOverFilter)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        // Send conflicting rules - specific disk should take precedence
        ui32 version = 1;
        double readBwCoef = 0.5;
        SendThrottlingConfig(
            volume,
            version,
            {CreateFilterRule(
                 {cloudId},
                 {folderId},
                 {NProto::STORAGE_MEDIA_HDD},
                 0.3),
             CreateSpecificDisksRule({diskId}, readBwCoef)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify specific disk rule applied
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * readBwCoef,
            policy.GetMaxReadBandwidth());
    }

    Y_UNIT_TEST(ShouldApplyFirstMatchingFilterRule)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        // Place a narrow filter before a broader matching fallback.
        ui32 version = 1;
        double readBwCoef = 0.5;
        auto ruleA = CreateFilterRule(
            {cloudId},
            {folderId},
            {NProto::STORAGE_MEDIA_HDD},
            readBwCoef);
        auto ruleB = CreateFilterRule(
            {cloudId},
            {},
            {},
            0.3);
        SendThrottlingConfig(volume, version, {ruleA, ruleB});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify that a later matching filter cannot replace the first one.
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * readBwCoef,
            policy.GetMaxReadBandwidth());
    }

    Y_UNIT_TEST(ShouldApplyCorrectRuleBasedOnMediaKind)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume =
            CreateVolume(*runtime, diskId, NProto::STORAGE_MEDIA_SSD);

        // Rules with different media kinds
        ui32 version = 1;
        double readBwCoef = 0.5;
        SendThrottlingConfig(
            volume,
            version,
            {CreateFilterRule({}, {}, {NProto::STORAGE_MEDIA_HDD}, 0.3),
             CreateFilterRule(
                 {},
                 {},
                 {NProto::STORAGE_MEDIA_SSD},
                 readBwCoef)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify SSD rule applied
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * readBwCoef,
            policy.GetMaxReadBandwidth());
    }

    Y_UNIT_TEST(ShouldNotApplyToUnmatchedVolume)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        // Rule for different cloud
        ui32 version = 1;
        SendThrottlingConfig(
            volume,
            1,
            {CreateFilterRule({"other-cloud"}, {}, {}, 0.5)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Verify policy unchanged
        const auto& throttlingInfo = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(version, throttlingInfo.GetVersion());

        const auto& policy = throttlingInfo.GetActualPerformanceProfile();
        UNIT_ASSERT_VALUES_EQUAL(MaxBandwidth, policy.GetMaxReadBandwidth());
    }

    // Verify that the first matching VolumeThrottling Disks rule wins when
    // multiple rules include the same disk.
    Y_UNIT_TEST(ShouldApplyFirstMatchingDiskRule)
    {
        auto runtime = PrepareTestActorRuntime();
        TVolumeClient volume = CreateVolume(*runtime);

        // Send a rule for one disk followed by a rule for a group including it.
        SendThrottlingConfig(
            volume,
            1,
            {CreateSpecificDisksRule({diskId}, 0.5),
             CreateSpecificDisksRule({diskId, otherDiskId}, 0.3)});
        runtime->DispatchEvents({}, TDuration::Seconds(1));

        // Check that Volume uses the first rule and its bandwidth coefficient.
        const auto info = GetVolatileThrottlingInfo(volume);
        UNIT_ASSERT_VALUES_EQUAL(
            MaxBandwidth * 0.5,
            info.GetActualPerformanceProfile().GetMaxReadBandwidth());
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeActorShapingThrottlingTest)
{
    Y_UNIT_TEST(ShouldAddShapingDelayAndScheduleResponseOnSuccess)
    {
        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetThrottlingEnabled(true);
        {
            auto* quota = storageConfig.MutableShapingThrottlerConfig()
                              ->MutableHddQuota();
            quota->MutableWrite()->SetIops(1);
            quota->MutableWrite()->SetBandwidth(1_MB);
            quota->SetExpectedIoParallelism(1);
            quota->SetMaxBudget(1);
            quota->SetBudgetRefillTime(1000);
            quota->SetBudgetSpendRate(1.0);
        }

        auto runtime = PrepareTestActorRuntime(storageConfig);
        TVolumeClient volume = CreateVolume(*runtime);
        volume.UpdateVolumeConfig(
            1_GB,      // maxBandwidth
            100'000,   // maxIops
            100,       // burstPercentage
            1000_MB,   // maxPostponedWeight
            true,      // throttlingEnabled
            2,         // version
            NProto::STORAGE_MEDIA_HDD,
            2048,       // block count per partition
            diskId,     // diskId
            cloudId,    // cloudId
            folderId,   // folderId
            2,          // partitions count
            2           // blocksPerStripe
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        bool firstWriteRequest = true;
        TDuration scheduledDelay;
        TAutoPtr<IEventHandle> scheduledResponse;

        runtime->SetScheduledEventFilter(
            [&](TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& event,
                TDuration delay,
                TInstant& deadline)
            {
                Y_UNUSED(runtime);

                if (event->GetTypeRewrite() ==
                        TEvService::EvWriteBlocksResponse &&
                    delay != TDuration::Zero())
                {
                    scheduledDelay = delay;
                    scheduledResponse = event.Release();
                    deadline = runtime.GetCurrentTime();
                    return true;
                }

                return false;
            });

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                if (event->GetTypeRewrite() ==
                    TEvService::EvWriteBlocksRequest) {
                    if (firstWriteRequest) {
                        firstWriteRequest = false;
                        auto* msg =
                            event->Get<TEvService::TEvWriteBlocksRequest>();
                        msg->CallContext->AddTime(
                            EProcessingStage::Postponed,
                            TDuration::MilliSeconds(20));
                        auto& headers = *msg->Record.MutableHeaders();
                        headers.SetLatencyTimingRequested(true);
                        headers.MutableInternal()->SetParallelSplitPart(true);
                        headers.MutableInternal()->SetVolumeThrottleDelayUs(
                            123);
                        return false;
                    }

                    runtime.SendAsync(new IEventHandle(
                        /*recipient=*/event->Sender,   // volume actor
                        /*sender=*/event->Recipient,   // partition actor
                        new TEvService::TEvWriteBlocksResponse(MakeError(S_OK)),
                        0,   // flags
                        event->Cookie,
                        nullptr));
                    return true;
                }

                return false;
            });

        volume.SendWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1000),
            clientInfo.GetClientId(),
            1);

        runtime->DispatchEvents({}, TDuration::MilliSeconds(10));
        UNIT_ASSERT(scheduledResponse);
        UNIT_ASSERT_UNEQUAL(TDuration::Zero(), scheduledDelay);

        runtime->Send(scheduledResponse.Release());
        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());

        const auto& headers = response->Record.GetHeaders();
        UNIT_ASSERT(headers.HasThrottleDelayUs());
        UNIT_ASSERT(headers.GetSplitPostponedUs() >= 123);
        UNIT_ASSERT_VALUES_EQUAL(
            headers.GetSplitPostponedUs() + scheduledDelay.MicroSeconds(),
            headers.GetThrottleDelayUs());
        const auto& throttler = headers.GetThrottler();
        UNIT_ASSERT_VALUES_EQUAL(0, throttler.GetDelay());
        UNIT_ASSERT_VALUES_EQUAL(
            scheduledDelay.MicroSeconds(),
            throttler.GetShapingDelay());
    }

    Y_UNIT_TEST(ShouldNotApplyShapingDelayOnFailure)
    {
        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetThrottlingEnabled(true);
        {
            auto* quota = storageConfig.MutableShapingThrottlerConfig()
                              ->MutableHddQuota();
            quota->MutableWrite()->SetIops(10);
            quota->MutableWrite()->SetBandwidth(10_MB);
            quota->SetExpectedIoParallelism(1);
            quota->SetMaxBudget(1);
            quota->SetBudgetRefillTime(1000);
            quota->SetBudgetSpendRate(1.0);
        }

        auto runtime = PrepareTestActorRuntime(storageConfig);
        TVolumeClient volume = CreateVolume(*runtime);
        volume.UpdateVolumeConfig(
            1_GB,      // maxBandwidth
            100'000,   // maxIops
            100,       // burstPercentage
            1000_MB,   // maxPostponedWeight
            true,      // throttlingEnabled
            2,         // version
            NProto::STORAGE_MEDIA_HDD,
            2048,       // block count per partition
            diskId,     // diskId
            cloudId,    // cloudId
            folderId,   // folderId
            2,          // partitions count
            2           // blocksPerStripe
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        bool firstWriteResponse = true;
        bool scheduled = false;

        runtime->SetScheduledEventFilter(
            [&](TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& event,
                TDuration delay,
                TInstant& deadline)
            {
                Y_UNUSED(runtime);
                Y_UNUSED(delay);
                Y_UNUSED(deadline);

                if (event->GetTypeRewrite() ==
                    TEvService::TEvWriteBlocksResponse::EventType)
                {
                    scheduled = true;
                }
                return false;
            });

        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) -> bool
            {
                if (event->GetTypeRewrite() ==
                    TEvService::EvWriteBlocksResponse) {
                    if (firstWriteResponse) {
                        auto* response =
                            event->Get<TEvService::TEvWriteBlocksResponse>();
                        UNIT_ASSERT_VALUES_EQUAL(S_OK, response->GetStatus());
                        *response->Record.MutableError() =
                            MakeError(E_REJECTED);
                        firstWriteResponse = false;
                    }
                }

                return false;
            });

        volume.SendWriteBlocksRequest(
            TBlockRange64::WithLength(0, 1000),
            clientInfo.GetClientId(),
            1);

        auto response = volume.RecvWriteBlocksResponse();
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response->GetStatus());
        UNIT_ASSERT_C(!scheduled, "Failure response should not be scheduled");

        const auto& throttler = response->Record.GetHeaders().GetThrottler();
        UNIT_ASSERT_VALUES_EQUAL(0, throttler.GetShapingDelay());
    }

    Y_UNIT_TEST(ShouldNotApplyShapingDelayWhenThrottlingIsDisabled)
    {
        NProto::TStorageServiceConfig storageConfig;
        storageConfig.SetThrottlingEnabled(false);
        {
            auto* quota = storageConfig.MutableShapingThrottlerConfig()
                              ->MutableHddQuota();
            quota->MutableWrite()->SetIops(10);
            quota->MutableWrite()->SetBandwidth(10_MB);
            quota->SetExpectedIoParallelism(1);
            quota->SetMaxBudget(1);
            quota->SetBudgetRefillTime(1000);
            quota->SetBudgetSpendRate(1.0);
        }

        auto runtime = PrepareTestActorRuntime(storageConfig);
        TVolumeClient volume = CreateVolume(*runtime);
        volume.UpdateVolumeConfig(
            1_GB,      // maxBandwidth
            100'000,   // maxIops
            100,       // burstPercentage
            1000_MB,   // maxPostponedWeight
            true,      // throttlingEnabled
            2,         // version
            NProto::STORAGE_MEDIA_HDD,
            2048,       // block count per partition
            diskId,     // diskId
            cloudId,    // cloudId
            folderId,   // folderId
            2,          // partitions count
            2           // blocksPerStripe
        );

        auto clientInfo = CreateVolumeClientInfo(
            NProto::VOLUME_ACCESS_READ_WRITE,
            NProto::VOLUME_MOUNT_LOCAL,
            0);
        volume.AddClient(clientInfo);

        bool scheduled = false;
        runtime->SetScheduledEventFilter(
            [&](TTestActorRuntimeBase& runtime,
                TAutoPtr<IEventHandle>& event,
                TDuration delay,
                TInstant& deadline)
            {
                Y_UNUSED(runtime);
                Y_UNUSED(delay);
                Y_UNUSED(deadline);

                if (event->GetTypeRewrite() ==
                    TEvService::TEvWriteBlocksResponse::EventType)
                {
                    scheduled = true;
                }
                return false;
            });

        auto response = volume.WriteBlocks(
            TBlockRange64::WithLength(0, 1000),
            clientInfo.GetClientId(),
            1);

        UNIT_ASSERT_C(!scheduled, "Failure response should not be scheduled");
        const auto& throttler = response->Record.GetHeaders().GetThrottler();
        UNIT_ASSERT_VALUES_EQUAL(0, throttler.GetShapingDelay());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
