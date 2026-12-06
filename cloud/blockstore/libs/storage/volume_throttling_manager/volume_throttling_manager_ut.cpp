#include "volume_throttling_manager.h"

#include <cloud/blockstore/libs/configs_manager/events.h>
#include <cloud/blockstore/libs/configs_manager/testlib/dynconfig.h>

#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume_throttling_manager.h>
#include <cloud/blockstore/libs/storage/service/service_events_private.h>
#include <cloud/blockstore/libs/storage/testlib/test_runtime.h>
#include <cloud/blockstore/libs/storage/testlib/test_tablet.h>

#include <contrib/ydb/core/base/tablet.h>
#include <contrib/ydb/core/tablet/tablet_setup.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>
#include <optional>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

const ui32 defaultCycleSeconds = 5;
const ui32 nodeCount = 2;
const TString localVolumeActor = "actor-local";
const TString remoteVolumeActor = "actor-remote";

using TLocalVolumeInfo =
    TEvServicePrivate::TListLocalVolumeActorsResponse::TLocalVolumeActorInfo;

////////////////////////////////////////////////////////////////////////////////

class TDummyActor final: public TActor<TDummyActor>
{
public:
    TDummyActor()
        : TActor(&TThis::StateWork)
    {}

private:
    STFUNC(StateWork)
    {
        Y_UNUSED(ev);
    }
};

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<TTestActorRuntime> PrepareTestActorRuntime(
    NProto::TVolumeThrottlingServiceConfig initialConfig = {})
{
    auto runtime = std::make_unique<TTestBasicRuntime>(nodeCount);

    auto throttlingManager =
        CreateVolumeThrottlingManager(
            TDuration::Seconds(defaultCycleSeconds),
            std::make_shared<const NProto::TVolumeThrottlingServiceConfig>(
                std::move(initialConfig)));

    runtime->AddLocalService(
        MakeVolumeThrottlingManagerServiceId(),
        TActorSetupCmd(throttlingManager.release(), TMailboxType::Simple, 0));

    // Don't care what actor is behind StorageServiceId as we'll emulate
    // responses from it
    runtime->AddLocalService(
        MakeStorageServiceId(),
        TActorSetupCmd(new TDummyActor(), TMailboxType::Simple, 0));

    // Don't care what actors are behind this volume actor ID's as we don't test
    // their behaviour here
    runtime->AddLocalService(
        TActorId(runtime->GetNodeId(0), localVolumeActor),
        TActorSetupCmd(new TDummyActor(), TMailboxType::Simple, 0));

    runtime->AddLocalService(
        TActorId(runtime->GetNodeId(1), remoteVolumeActor),
        TActorSetupCmd(new TDummyActor(), TMailboxType::Simple, 0));

    SetupTabletServices(*runtime);

    return runtime;
}

// Respond to each list request with the supplied actors and mount flags.
void RouteNotifications(
    TTestActorRuntime& runtime,
    TVector<TLocalVolumeInfo> volumes)
{
    runtime.SetEventFilter(
        [volumes = std::move(volumes)](
            TTestActorRuntimeBase& runtime,
            TAutoPtr<IEventHandle>& event)
        {
            if (event->GetTypeRewrite() !=
                TEvServicePrivate::EvListLocalVolumeActorsRequest)
            {
                return false;
            }

            auto response = std::make_unique<
                TEvServicePrivate::TEvListLocalVolumeActorsResponse>();
            response->Volumes = volumes;
            runtime.Send(new IEventHandle(
                event->Sender,
                event->Recipient,
                response.release()));
            return true;
        });
}

// Submit one manual replacement and return the manager's acceptance result.
NProto::TError SetManualConfig(
    TTestActorRuntime& runtime,
    ui32 version,
    std::optional<double> coefficient = {})
{
    auto request = std::make_unique<
        TEvVolumeThrottlingManager::TEvUpdateVolumeThrottlingConfigRequest>();
    request->ThrottlingConfig.SetVersion(version);
    if (coefficient) {
        request->ThrottlingConfig.AddRules()->MutableCoefficients()
            ->SetMaxReadBandwidth(*coefficient);
    }

    const auto sender = runtime.AllocateEdgeActor();
    runtime.Send(new IEventHandle(
        MakeVolumeThrottlingManagerServiceId(), sender, request.release()));
    return runtime.GrabEdgeEvent<TEvVolumeThrottlingManager::
                                     TEvUpdateVolumeThrottlingConfigResponse>(
        sender)->Get()->Error;
}

// Read the next effective configuration delivered to the local volume edge.
TEvVolumeThrottlingManager::TVolumeThrottlingConfigPtr WaitForConfig(
    TTestActorRuntime& runtime,
    TActorId recipient)
{
    return runtime
        .GrabEdgeEvent<
            TEvVolumeThrottlingManager::TEvVolumeThrottlingConfigNotification>(
            recipient)
        ->Get()
        ->Config;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeThrottlingManagerTest)
{
    Y_UNIT_TEST(ShouldAcceptNewerConfig)
    {
        auto runtime = PrepareTestActorRuntime();

        // Send update config request with version 1
        auto updateRequest =
            std::make_unique<TEvVolumeThrottlingManager::
                                 TEvUpdateVolumeThrottlingConfigRequest>();
        updateRequest->ThrottlingConfig.SetVersion(1);

        auto sender = runtime->AllocateEdgeActor();
        runtime->Send(
            new IEventHandle(
                MakeVolumeThrottlingManagerServiceId(),
                sender,
                updateRequest.release()),
            0,
            true);

        auto response =
            runtime
                ->GrabEdgeEvent<TEvVolumeThrottlingManager::
                                    TEvUpdateVolumeThrottlingConfigResponse>();
        UNIT_ASSERT_C(!HasError(response->Error), "Error: " << response->Error);
    }

    Y_UNIT_TEST(ShouldRejectOlderConfig)
    {
        auto runtime = PrepareTestActorRuntime();

        // Send valid config first
        {
            auto updateRequest =
                std::make_unique<TEvVolumeThrottlingManager::
                                     TEvUpdateVolumeThrottlingConfigRequest>();
            updateRequest->ThrottlingConfig.SetVersion(10);

            auto sender = runtime->AllocateEdgeActor();
            runtime->Send(new IEventHandle(
                MakeVolumeThrottlingManagerServiceId(),
                sender,
                updateRequest.release()));
            auto response = runtime->GrabEdgeEvent<
                TEvVolumeThrottlingManager::
                    TEvUpdateVolumeThrottlingConfigResponse>();
            UNIT_ASSERT_C(
                !HasError(response->Error),
                "Error: " << response->Error);
        }

        // Send older version
        {
            auto updateRequest =
                std::make_unique<TEvVolumeThrottlingManager::
                                     TEvUpdateVolumeThrottlingConfigRequest>();
            updateRequest->ThrottlingConfig.SetVersion(5);

            auto sender = runtime->AllocateEdgeActor();
            runtime->Send(new IEventHandle(
                MakeVolumeThrottlingManagerServiceId(),
                sender,
                updateRequest.release()));

            auto response = runtime->GrabEdgeEvent<
                TEvVolumeThrottlingManager::
                    TEvUpdateVolumeThrottlingConfigResponse>();
            UNIT_ASSERT(HasError(response->Error));
            UNIT_ASSERT_VALUES_EQUAL(E_FAIL, response->Error.GetCode());
            UNIT_ASSERT_STRING_CONTAINS(
                response->Error.GetMessage(),
                "version older then (or equal to) the known one");
        }
    }

    Y_UNIT_TEST(ShouldNotifyLocalVolumes)
    {
        auto runtime = PrepareTestActorRuntime();

        int notifyCount = 0;
        bool listRequestObserved = false;
        runtime->SetEventFilter(
            [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            {
                switch (event->GetTypeRewrite()) {
                    case TEvServicePrivate::EvListLocalVolumeActorsRequest: {
                        listRequestObserved = true;

                        auto response = std::make_unique<
                            TEvServicePrivate::
                                TEvListLocalVolumeActorsResponse>();
                        response->Volumes = {
                            {.VolumeActor = TActorId(
                                 runtime.GetNodeId(0),
                                 localVolumeActor),
                             .HasLocalMountSession = true},   // Local
                            {.VolumeActor = TActorId(
                                 runtime.GetNodeId(1),
                                 remoteVolumeActor)},   // Remote
                        };

                        runtime.Send(new IEventHandle(
                            event->Sender,
                            event->Recipient,
                            response.release()));

                        return true;
                    }
                    case TEvVolumeThrottlingManager::
                        EvVolumeThrottlingConfigNotification: {
                        UNIT_ASSERT_EQUAL(
                            event->Recipient.NodeId(),
                            runtime.GetNodeId(0));
                        ++notifyCount;
                        return true;
                    }
                    default:
                        return false;
                }
            });

        // Setup config
        {
            auto updateRequest =
                std::make_unique<TEvVolumeThrottlingManager::
                                     TEvUpdateVolumeThrottlingConfigRequest>();
            updateRequest->ThrottlingConfig.SetVersion(1);

            auto sender = runtime->AllocateEdgeActor();
            runtime->Send(new IEventHandle(
                MakeVolumeThrottlingManagerServiceId(),
                sender,
                updateRequest.release()));
            auto response = runtime->GrabEdgeEvent<
                TEvVolumeThrottlingManager::
                    TEvUpdateVolumeThrottlingConfigResponse>();
            UNIT_ASSERT_C(
                !HasError(response->Error),
                "Error: " << response->Error);
        }

        runtime->DispatchEvents({}, TDuration::Seconds(defaultCycleSeconds));

        UNIT_ASSERT_C(
            listRequestObserved,
            "No TEvServicePrivate::EvListLocalVolumeActorsRequest observed");

        UNIT_ASSERT_VALUES_EQUAL(
            1,
            notifyCount);   // Only local volume notified
    }

    Y_UNIT_TEST(ShouldRejectInvalidCoefficients)
    {
        auto runtime = PrepareTestActorRuntime();
        auto sender = runtime->AllocateEdgeActor();

        ui32 version = 1;
        auto testInvalidConfig = [&](auto&&... configSetup)
        {
            auto updateRequest =
                std::make_unique<TEvVolumeThrottlingManager::
                                     TEvUpdateVolumeThrottlingConfigRequest>();
            updateRequest->ThrottlingConfig.SetVersion(version++);
            (configSetup(*updateRequest->ThrottlingConfig.AddRules()), ...);

            runtime->Send(
                new IEventHandle(
                    MakeVolumeThrottlingManagerServiceId(),
                    sender,
                    updateRequest.release()),
                0,
                true);

            auto response = runtime->GrabEdgeEvent<
                TEvVolumeThrottlingManager::
                    TEvUpdateVolumeThrottlingConfigResponse>();
            UNIT_ASSERT(HasError(response.Get()->Error));
            UNIT_ASSERT_VALUES_EQUAL(
                E_ARGUMENT,
                response.Get()->Error.GetCode());
            // Check that the manager returns diagnostics to the caller.
            UNIT_ASSERT_STRING_CONTAINS(
                response.Get()->Error.GetMessage(),
                ".Coefficients.");
        };

        // Test negative coefficient
        testInvalidConfig(
            [](NProto::TVolumeThrottlingRule& rule)
            {
                rule.MutableDisks()->AddDiskIds("vol0");
                rule.MutableCoefficients()->SetMaxReadBandwidth(-0.5);
            });

        // Test coefficient > 1.0
        testInvalidConfig(
            [](NProto::TVolumeThrottlingRule& rule)
            {
                rule.MutableDisks()->AddDiskIds("vol0");
                rule.MutableCoefficients()->SetMaxReadBandwidth(1.5);
            });

        // Test multiple invalid coefficients in one rule
        testInvalidConfig(
            [](NProto::TVolumeThrottlingRule& rule)
            {
                rule.MutableDisks()->AddDiskIds("vol0");
                rule.MutableCoefficients()->SetMaxReadBandwidth(0.5);
                rule.MutableCoefficients()->SetMaxWriteBandwidth(
                    2.0);   // Invalid
            });

        // Test valid rule with invalid rule in same config
        testInvalidConfig(
            [](NProto::TVolumeThrottlingRule& rule)
            {
                // Valid rule
                rule.MutableDisks()->AddDiskIds("vol1");
                rule.MutableCoefficients()->SetMaxReadBandwidth(0.5);
            },
            [](NProto::TVolumeThrottlingRule& rule)
            {
                // Invalid rule
                rule.MutableDisks()->AddDiskIds("vol2");
                rule.MutableCoefficients()->SetMaxReadBandwidth(-0.1);
            });
    }

    // Verify that VolumeThrottling rejects NaN and infinity but accepts a valid
    // CLI update with the same version.
    Y_UNIT_TEST(ShouldRejectNonFiniteCoefficients)
    {
        auto runtime = PrepareTestActorRuntime();
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            SetManualConfig(
                *runtime,
                1,
                std::numeric_limits<double>::quiet_NaN())
                .GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            E_ARGUMENT,
            SetManualConfig(
                *runtime,
                1,
                std::numeric_limits<double>::infinity())
                .GetCode());
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 1, 0.5)));
    }

    // Verify that VolumeThrottling startup rules reach Volume without waiting
    // for a ConfigsManager response.
    Y_UNIT_TEST(ShouldApplyStartupConfiguration)
    {
        // Start the manager with configuration rules and route notifications.
        NProto::TVolumeThrottlingServiceConfig config;
        config.AddRules()->MutableCoefficients()->SetMaxReadBandwidth(0.5);
        auto runtime = PrepareTestActorRuntime(std::move(config));
        const auto recipient = runtime->AllocateEdgeActor();
        RouteNotifications(*runtime, {{recipient, true}});

        // Request another delivery and check the startup rules and delivery
        // version.
        runtime->Send(new IEventHandle(
            MakeVolumeThrottlingManagerServiceId(), recipient,
            new TEvents::TEvWakeup()));
        const auto received = WaitForConfig(*runtime, recipient);
        UNIT_ASSERT_VALUES_EQUAL(1, received->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            0.5,
            received->GetRules(0).GetCoefficients().GetMaxReadBandwidth());
    }

    // Verify that VolumeThrottling CLI rules override configuration rules and
    // clearing CLI rules applies the latest configuration update.
    Y_UNIT_TEST(ShouldRestoreLatestBaseAfterManualOverride)
    {
        // Deliver the initial throttling configuration.
        auto runtime = PrepareTestActorRuntime();
        const auto recipient = runtime->AllocateEdgeActor();
        RouteNotifications(*runtime, {{recipient, true}});
        auto provider = std::make_shared<
            NTestDynconfig::TTestBlockstoreConfigProvider>();
        auto* base = provider->Config.MutableVolumeThrottling();
        base->AddRules()->MutableCoefficients()->SetMaxReadBandwidth(0.5);
        provider->Publish();
        NTestDynconfig::SendDynconfigTo(
            *runtime, MakeVolumeThrottlingManagerServiceId(), provider);
        auto received = WaitForConfig(*runtime, recipient);
        UNIT_ASSERT_VALUES_EQUAL(
            0.5,
            received->GetRules(0).GetCoefficients().GetMaxReadBandwidth());

        // Apply CLI rules, then update configuration rules.
        // Check that the common delivery version advances while the selected
        // CLI rules remain unchanged.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 1, 0.25)));
        received = WaitForConfig(*runtime, recipient);
        const auto deliveryVersion = received->GetVersion();
        base->MutableRules(0)->MutableCoefficients()->SetMaxReadBandwidth(0.125);
        provider->Publish();
        runtime->Send(new IEventHandle(
            MakeVolumeThrottlingManagerServiceId(),
            recipient,
            new TEvConfigsManager::TEvConfigChanged(provider->Get())));
        received = WaitForConfig(*runtime, recipient);
        UNIT_ASSERT_VALUES_EQUAL(deliveryVersion + 1, received->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            0.25,
            received->GetRules(0).GetCoefficients().GetMaxReadBandwidth());

        // Clear CLI rules with the maximum CLI version and check that the
        // latest configuration rules are delivered with the next delivery
        // version.
        const auto maxManualVersion = std::numeric_limits<ui32>::max();
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, maxManualVersion)));
        received = WaitForConfig(*runtime, recipient);
        UNIT_ASSERT_VALUES_EQUAL(deliveryVersion + 2, received->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            0.125,
            received->GetRules(0).GetCoefficients().GetMaxReadBandwidth());

        // Remove configuration rules and check that a repeated CLI version
        // fails.
        provider->Config.ClearVolumeThrottling();
        provider->Publish();
        NTestDynconfig::SendDynconfigTo(
            *runtime, MakeVolumeThrottlingManagerServiceId(), provider);
        received = WaitForConfig(*runtime, recipient);
        UNIT_ASSERT_VALUES_EQUAL(0, received->RulesSize());
        UNIT_ASSERT(HasError(SetManualConfig(*runtime, maxManualVersion, 0.5)));
    }

    // Verify that only actors marked HasLocalMountSession receive CLI rules,
    // other actors receive configuration updates, and source changes advance
    // the delivery version.
    Y_UNIT_TEST(ShouldSelectConfigurationForEachLocalVolume)
    {
        // List two local actors; only the first has HasLocalMountSession set.
        auto runtime = PrepareTestActorRuntime();
        const auto first = runtime->AllocateEdgeActor();
        const auto second = runtime->AllocateEdgeActor();
        RouteNotifications(*runtime, {{first, true}, {second, false}});
        auto provider =
            std::make_shared<NTestDynconfig::TTestBlockstoreConfigProvider>();
        auto* base = provider->Config.MutableVolumeThrottling();
        base->AddRules()->MutableCoefficients()->SetMaxReadBandwidth(0.5);

        // Check the selected rule and common delivery version for both actors.
        const auto checkConfigs =
            [&](ui32 version, double firstCoefficient, double secondCoefficient)
        {
            const auto firstConfig = WaitForConfig(*runtime, first);
            const auto secondConfig = WaitForConfig(*runtime, second);
            UNIT_ASSERT_VALUES_EQUAL(version, firstConfig->GetVersion());
            UNIT_ASSERT_VALUES_EQUAL(version, secondConfig->GetVersion());
            UNIT_ASSERT_VALUES_EQUAL(1, firstConfig->RulesSize());
            UNIT_ASSERT_VALUES_EQUAL(1, secondConfig->RulesSize());
            UNIT_ASSERT_VALUES_EQUAL(
                firstCoefficient,
                firstConfig->GetRules(0)
                    .GetCoefficients()
                    .GetMaxReadBandwidth());
            UNIT_ASSERT_VALUES_EQUAL(
                secondCoefficient,
                secondConfig->GetRules(0)
                    .GetCoefficients()
                    .GetMaxReadBandwidth());
        };
        provider->Publish();
        NTestDynconfig::SendDynconfigTo(
            *runtime,
            MakeVolumeThrottlingManagerServiceId(),
            provider);
        checkConfigs(1, 0.5, 0.5);

        // Apply CLI to the first actor and configuration updates to the second.
        // Keep delivery versions independent of the CLI request's version.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 42, 0.25)));
        checkConfigs(2, 0.25, 0.5);
        base->MutableRules(0)->MutableCoefficients()->SetMaxReadBandwidth(
            0.125);
        provider->Publish();
        NTestDynconfig::SendDynconfigTo(
            *runtime,
            MakeVolumeThrottlingManagerServiceId(),
            provider);
        checkConfigs(3, 0.25, 0.125);

        // Clear the first actor's mount flag without changing either rule list.
        // Deliver configuration rules with a new version for the source change.
        RouteNotifications(*runtime, {{first, false}, {second, false}});
        runtime->Send(new IEventHandle(
            MakeVolumeThrottlingManagerServiceId(),
            first,
            new TEvents::TEvWakeup()));
        checkConfigs(4, 0.125, 0.125);

        // Reorder an unchanged list and reuse the delivery version.
        RouteNotifications(*runtime, {{second, false}, {first, false}});
        runtime->Send(new IEventHandle(
            MakeVolumeThrottlingManagerServiceId(),
            first,
            new TEvents::TEvWakeup()));
        checkConfigs(4, 0.125, 0.125);

        // Set the second actor's mount flag and deliver the current CLI rules.
        RouteNotifications(*runtime, {{first, false}, {second, true}});
        runtime->Send(new IEventHandle(
            MakeVolumeThrottlingManagerServiceId(),
            first,
            new TEvents::TEvWakeup()));
        checkConfigs(5, 0.125, 0.25);

        // Clear CLI rules and restore configuration rules for both actors.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 43)));
        checkConfigs(6, 0.125, 0.125);
    }

    // Verify that actors receiving the same source share one immutable config
    // and that a later updates leaves earlier deliveries unchanged.
    Y_UNIT_TEST(ShouldShareImmutableConfigurationsBetweenRecipients)
    {
        // Use two actors with HasLocalMountSession and two without it.
        auto runtime = PrepareTestActorRuntime();
        const TVector<TActorId> recipients = {
            runtime->AllocateEdgeActor(),
            runtime->AllocateEdgeActor(),
            runtime->AllocateEdgeActor(),
            runtime->AllocateEdgeActor()};
        RouteNotifications(
            *runtime,
            {{recipients[0], true},
             {recipients[1], true},
             {recipients[2], false},
             {recipients[3], false}});

        // Check that each pair receives the same configuration object.
        const auto receiveConfigs = [&]
        {
            TVector<TEvVolumeThrottlingManager::TVolumeThrottlingConfigPtr>
                configs;
            for (const auto& recipient: recipients) {
                configs.push_back(WaitForConfig(*runtime, recipient));
                UNIT_ASSERT(configs.back());
            }

            UNIT_ASSERT(configs[0] == configs[1]);
            UNIT_ASSERT(configs[2] == configs[3]);
            return configs;
        };

        // Deliver one configuration object to all actors without CLI rules.
        auto provider =
            std::make_shared<NTestDynconfig::TTestBlockstoreConfigProvider>();
        provider->Config.MutableVolumeThrottling()
            ->AddRules()
            ->MutableCoefficients()
            ->SetMaxReadBandwidth(0.5);
        provider->Publish();
        NTestDynconfig::SendDynconfigTo(
            *runtime,
            MakeVolumeThrottlingManagerServiceId(),
            provider);
        const auto initial = receiveConfigs();
        UNIT_ASSERT(initial[0] == initial[2]);

        // Share distinct objects between CLI and configuration recipients.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 42, 0.25)));
        const auto previous = receiveConfigs();
        UNIT_ASSERT(previous[0] != previous[2]);
        UNIT_ASSERT_VALUES_EQUAL(2, previous[0]->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(2, previous[2]->GetVersion());

        // Retain earlier deliveries while replacing the CLI configuration.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 43, 0.125)));
        const auto current = receiveConfigs();
        UNIT_ASSERT(current[0] != previous[0]);
        UNIT_ASSERT(current[2] != previous[2]);
        UNIT_ASSERT_VALUES_EQUAL(3, current[0]->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(3, current[2]->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            0.125,
            current[0]->GetRules(0).GetCoefficients().GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(2, previous[0]->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(2, previous[2]->GetVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            0.25,
            previous[0]->GetRules(0).GetCoefficients().GetMaxReadBandwidth());
        UNIT_ASSERT_VALUES_EQUAL(
            0.5,
            previous[2]->GetRules(0).GetCoefficients().GetMaxReadBandwidth());
    }

    // Verify that VolumeThrottling CLI updates share one periodic wakeup.
    Y_UNIT_TEST(ShouldKeepOneNotificationTimer)
    {
        auto runtime = PrepareTestActorRuntime();
        ui32 timers = 0;
        runtime->SetScheduledEventFilter(
            [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event,
                TDuration, TInstant&)
            {
                if (event->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                    ++timers;
                }
                return false;
            });

        // Apply two CLI updates before the pending wakeup can run.
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 1, 0.5)));
        UNIT_ASSERT(!HasError(SetManualConfig(*runtime, 2, 0.25)));
        UNIT_ASSERT_VALUES_EQUAL(1, timers);
    }
}

}   // namespace NCloud::NBlockStore::NStorage
