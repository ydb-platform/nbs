#include "volume_throttling_manager.h"

#include <cloud/blockstore/libs/configs_manager/events.h>
#include <cloud/blockstore/libs/configs_manager/public.h>
#include <cloud/blockstore/libs/storage/api/service.h>
#include <cloud/blockstore/libs/storage/api/volume_throttling_manager.h>
#include <cloud/blockstore/libs/storage/service/service_events_private.h>
#include <cloud/blockstore/libs/storage/volume_throttling_manager/model/helpers.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <util/generic/hash.h>
#include <util/generic/ylimits.h>

#include <google/protobuf/util/message_differencer.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Copy configuration rules into an unversioned delivery payload.
NProto::TVolumeThrottlingConfig MakeVolumeThrottlingConfig(
    const NProto::TVolumeThrottlingServiceConfig& config)
{
    NProto::TVolumeThrottlingConfig result;
    result.MutableRules()->CopyFrom(config.GetRules());
    return result;
}

class TVolumeThrottlingManagerActor final
    : public NActors::TActorBootstrapped<TVolumeThrottlingManagerActor>
{
private:
    using TLocalVolumeInfo =
        TEvServicePrivate::TListLocalVolumeActorsResponse::TLocalVolumeActorInfo;

    const TDuration CycleTime;

    // Both configurations target only Volume actors running on this node.
    // Nonempty CLI rules go to actors with mount sessions in this node's
    // ServiceActor (HasLocalMountSession); other local actors receive
    // ServerConfig. Without CLI rules, every local actor receives ServerConfig.

    // Last accepted CLI configuration and its caller-supplied version.
    NProto::TVolumeThrottlingConfig CliConfig;

    // Last accepted throttling configuration. Always non-null.
    TVolumeThrottlingConfigPtr ServerConfig;

    // Common delivery version for CLI and configuration rules. Increase on:
    // 1. An accepted CLI update, including clearing the override.
    // 2. A change to effective configuration rules, even while CLI is active.
    // 3. A change to HasLocalMountSession for a previously listed actor while
    //    CLI is active, switching between CLI and configuration rules.
    // Unchanged retries reuse this version. CLI input versions are independent.
    ui32 DeliveryVersion = 0;

    // Last accepted list of registered local actors and their mount flags.
    TVector<TLocalVolumeInfo> Volumes;

    bool WakeupScheduled = false;

public:
    TVolumeThrottlingManagerActor(
        TDuration cycleTime,
        TVolumeThrottlingConfigPtr initialConfig);

    void Bootstrap(const TActorContext& ctx);

private:
    // Increment the delivery version, or return an error if ui32 is exhausted.
    NProto::TError AdvanceDeliveryVersion();

    // Check whether mount flags switch a previously listed actor between CLI
    // and configuration rules while CLI rules are active.
    bool HasConfigSourceChanges(const TVector<TLocalVolumeInfo>& volumes) const;

    NProto::TError UpdateConfig(NProto::TVolumeThrottlingConfig newConfig);

    // Update configuration rules and trigger delivery of the selected rules.
    void ApplyBaseConfig(
        const IBlockstoreConfigPtr& blockstoreConfig,
        const TActorContext& ctx);

    void NotifyVolumes(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void HandleConfigChanged(
        const TEvConfigsManager::TEvConfigChanged::TPtr& ev,
        const TActorContext& ctx);

    void HandleUpdateConfig(
        TEvVolumeThrottlingManager::TEvUpdateVolumeThrottlingConfigRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleListLocalVolumeActorsResponse(
        TEvServicePrivate::TEvListLocalVolumeActorsResponse::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWakeup(
        TEvents::TEvWakeup::TPtr& ev,
        const NActors::TActorContext& ctx);
};

TVolumeThrottlingManagerActor::TVolumeThrottlingManagerActor(
    TDuration cycleTime,
    TVolumeThrottlingConfigPtr initialConfig)
    : CycleTime(cycleTime)
    , ServerConfig(std::move(initialConfig))
{
    if (ServerConfig->RulesSize()) {
        DeliveryVersion = 1;
    }
}

void TVolumeThrottlingManagerActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    ctx.Send(
        MakeConfigsManagerServiceId(),
        new TEvConfigsManager::TEvSetConfigSubscriptionRequest());

    LOG_INFO(
        ctx,
        TBlockStoreComponents::SERVICE,
        "Volume Throttling Manager started. Delivery version: %u",
        DeliveryVersion);

    NotifyVolumes(ctx);
}

NProto::TError TVolumeThrottlingManagerActor::AdvanceDeliveryVersion()
{
    if (DeliveryVersion == Max<ui32>()) {
        return MakeError(
            E_INVALID_STATE,
            "Volume Throttling delivery version exhausted");
    }

    ++DeliveryVersion;

    return {};
}

bool TVolumeThrottlingManagerActor::HasConfigSourceChanges(
    const TVector<TLocalVolumeInfo>& volumes) const
{
    // Without CLI rules, all actors use configuration rules; mount changes
    // cannot switch the source.
    if (!CliConfig.RulesSize()) {
        return false;
    }

    // Compare mount flags by actor ID, independently of list order.
    THashMap<TActorId, bool> previousMountState;
    previousMountState.reserve(Volumes.size());
    for (const auto& volume: Volumes) {
        previousMountState.emplace(
            volume.VolumeActor,
            volume.HasLocalMountSession);
    }

    // Check source changes only for actors in both lists.
    for (const auto& volume: volumes) {
        const auto previous = previousMountState.find(volume.VolumeActor);
        if (previous != previousMountState.end() &&
            previous->second != volume.HasLocalMountSession)
        {
            return true;
        }
    }
    return false;
}

NProto::TError TVolumeThrottlingManagerActor::UpdateConfig(
    NProto::TVolumeThrottlingConfig newConfig)
{
    if (CliConfig.GetVersion() >= newConfig.GetVersion()) {
        return MakeError(
            E_FAIL,
            TStringBuilder() << "Received throttler config with version "
                                "older then (or equal to) the known one's: ("
                             << newConfig.GetVersion() << ") <= ("
                             << CliConfig.GetVersion() << ")");
    }

    auto error = ValidateThrottlingConfigRules(newConfig.GetRules());
    if (HasError(error)) {
        return error;
    }

    // Assign a new delivery version before accepting the CLI replacement.
    // An empty CLI rule list restores configuration rules for CLI recipients.
    error = AdvanceDeliveryVersion();
    if (HasError(error)) {
        return error;
    }

    CliConfig = std::move(newConfig);

    return {};
}

void TVolumeThrottlingManagerActor::ApplyBaseConfig(
    const IBlockstoreConfigPtr& blockstoreConfig,
    const TActorContext& ctx)
{
    auto config = blockstoreConfig->GetVolumeThrottlingConfig();
    if (google::protobuf::util::MessageDifferencer::Equals(
            *config,
            *ServerConfig))
    {
        return;
    }

    // Advance delivery even during CLI override: actors outside CLI scope
    // must receive changes to the configuration rules.
    const auto error = AdvanceDeliveryVersion();
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TBlockStoreComponents::SERVICE,
            "%s",
            FormatError(error).c_str());
        return;
    }

    ServerConfig = std::move(config);

    LOG_INFO(
        ctx,
        TBlockStoreComponents::SERVICE,
        "Updated service throttling, CLI override for local mounts %s, "
        "CLI version %u, delivery version %u",
        CliConfig.RulesSize() ? "active" : "inactive",
        CliConfig.GetVersion(),
        DeliveryVersion);

    NotifyVolumes(ctx);
}

void TVolumeThrottlingManagerActor::NotifyVolumes(const TActorContext& ctx)
{
    if (DeliveryVersion == 0) {
        return;
    }

    NCloud::Send(
        ctx,
        MakeStorageServiceId(),
        std::make_unique<TEvServicePrivate::TEvListLocalVolumeActorsRequest>());

    if (!WakeupScheduled) {
        WakeupScheduled = true;
        NCloud::Schedule<TEvents::TEvWakeup>(ctx, CycleTime);
    }
}

STFUNC(TVolumeThrottlingManagerActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        IgnoreFunc(TEvConfigsManager::TEvSetConfigSubscriptionResponse);
        HFunc(TEvConfigsManager::TEvConfigChanged, HandleConfigChanged);
        IgnoreFunc(TEvConfigsManager::TEvRemoveConfigSubscriptionResponse);
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(
            TEvVolumeThrottlingManager::
                TEvUpdateVolumeThrottlingConfigRequest,
            HandleUpdateConfig);
        HFunc(
            TEvServicePrivate::TEvListLocalVolumeActorsResponse,
            HandleListLocalVolumeActorsResponse);
        HFunc(TEvents::TEvWakeup, HandleWakeup);
        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TVolumeThrottlingManagerActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    // Remove the local publication subscription.
    ctx.Send(
        MakeConfigsManagerServiceId(),
        new TEvConfigsManager::TEvRemoveConfigSubscriptionRequest());

    Die(ctx);
}

void TVolumeThrottlingManagerActor::HandleConfigChanged(
    const TEvConfigsManager::TEvConfigChanged::TPtr& ev,
    const TActorContext& ctx)
{
    // Accept configuration updates even while CLI rules are active, so actors
    // without a CLI override receive the latest configuration rules.
    ApplyBaseConfig(ev->Get()->Config, ctx);
}

void TVolumeThrottlingManagerActor::HandleUpdateConfig(
    TEvVolumeThrottlingManager::TEvUpdateVolumeThrottlingConfigRequest::
        TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* event = ev.Get();

    auto response =
        std::make_unique<TEvVolumeThrottlingManager::
                             TEvUpdateVolumeThrottlingConfigResponse>();
    response->Error = UpdateConfig(event->Get()->ThrottlingConfig);

    if (!HasError(response->Error)) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::SERVICE,
            "Applied CLI throttling version %u, override for local mounts %s, "
            "delivery version %u",
            CliConfig.GetVersion(),
            CliConfig.RulesSize() ? "active" : "inactive",
            DeliveryVersion);

        NotifyVolumes(ctx);
    }

    NCloud::Reply(ctx, *ev, std::move(response));
}

void TVolumeThrottlingManagerActor::HandleListLocalVolumeActorsResponse(
    TEvServicePrivate::TEvListLocalVolumeActorsResponse::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto& volumes = ev->Get()->Volumes;

    // Give a source switch a new delivery version even if both rule lists are
    // unchanged. Keep the old list if no new version can be allocated.
    if (HasConfigSourceChanges(volumes)) {
        const auto error = AdvanceDeliveryVersion();
        if (HasError(error)) {
            LOG_ERROR(
                ctx,
                TBlockStoreComponents::SERVICE,
                "%s",
                FormatError(error).c_str());
            return;
        }
    }
    Volumes = std::move(volumes);

    auto serverConfig = MakeVolumeThrottlingConfig(*ServerConfig);
    serverConfig.SetVersion(DeliveryVersion);
    auto cliConfig = CliConfig;
    cliConfig.SetVersion(DeliveryVersion);

    // Deliver configuration rules to every registered local Volume actor.
    // Send nonempty CLI rules instead only when HasLocalMountSession is true.
    for (const auto& volume: Volumes) {
        const auto& actorId = volume.VolumeActor;
        if (actorId.NodeId() != SelfId().NodeId()) {
            // Volume actor is not running on current node
            continue;
        }

        auto request =
            std::make_unique<TEvVolumeThrottlingManager::
                                 TEvVolumeThrottlingConfigNotification>();
        request->Config =
            CliConfig.RulesSize() && volume.HasLocalMountSession
                ? cliConfig
                : serverConfig;

        // VolumeProxy is unnecessary here:
        // 1. We've already filtered volumes running on the current node
        // 2. We don't want this message forwarded to other nodes
        NCloud::Send(ctx, actorId, std::move(request));
    }
}

void TVolumeThrottlingManagerActor::HandleWakeup(
    TEvents::TEvWakeup::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_UNUSED(ev);
    WakeupScheduled = false;
    NotifyVolumes(ctx);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

// Create the local rules owner without waiting for ConfigsManager startup.
NActors::IActorPtr CreateVolumeThrottlingManager(
    TDuration cycleTime,
    TVolumeThrottlingConfigPtr initialConfig)
{
    if (!initialConfig) {
        initialConfig =
            std::make_shared<const NProto::TVolumeThrottlingServiceConfig>();
    }
    return std::make_unique<TVolumeThrottlingManagerActor>(
        cycleTime,
        std::move(initialConfig));
}

}   // namespace NCloud::NBlockStore::NStorage
