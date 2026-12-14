#include "configs_manager.h"

#include "configs_manager_renderer.h"
#include "events.h"

#include <cloud/blockstore/libs/config/blockstore_config_management.h>
#include <cloud/blockstore/libs/config/opaque_config_parser.h>
#include <cloud/blockstore/libs/config/sections_update.h>
#include <cloud/blockstore/libs/kikimr/components.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/proto_helpers.h>
#include <cloud/storage/core/libs/config/config_preparation_diagnostics.h>
#include <cloud/storage/core/libs/diagnostics/critical_events.h>

#include <contrib/ydb/core/base/appdata.h>
#include <contrib/ydb/core/cms/console/configs_dispatcher.h>
#include <contrib/ydb/core/cms/console/console.h>
#include <contrib/ydb/core/mon/mon.h>
#include <contrib/ydb/core/protos/console_config.pb.h>
#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

#include <google/protobuf/util/message_differencer.h>

#include <memory>
#include <optional>

namespace NCloud::NBlockStore {

using namespace NActors;
using namespace NKikimr::NConsole;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 PrivateDatabaseConfigKind =
    NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem;

// Log static-only paths from an accepted source without exposing field values.
void LogIgnoredDynamicFields(
    const TActorContext& ctx,
    const NConfig::TConfigPreparationDiagnostics& diagnostics)
{
    for (const auto& [path, reason]: diagnostics.IgnoredPaths) {
        if (reason == NConfig::EConfigIgnoreReason::StaticOnly) {
            LOG_WARN_S(
                ctx,
                TBlockStoreComponents::CONFIGS_MANAGER,
                "Ignoring static-only field from dynamic "
                "PrivateDatabaseConfig: "
                    << path);
        }
    }
}

// Report each section's issues and collect every rejection for monitoring.
TString ReportConfigSectionsIssues(
    const TConfigSectionsUpdateReport& report,
    const TActorContext& ctx)
{
    TString rejectedSectionsReason;
    for (const auto& section: report.Sections) {
        // Keep nonfatal skips visible even if another rule rejects the section.
        for (const auto& issue: section.Issues) {
            LOG_WARN_S(ctx, TBlockStoreComponents::CONFIGS_MANAGER, issue);
        }
        if (!HasError(section.RejectionError)) {
            continue;
        }

        // Report each rejection and preserve their order in the monitoring
        // text.
        const TString reason = FormatConfigSectionRejection(section);
        if (!rejectedSectionsReason.empty()) {
            rejectedSectionsReason += "; ";
        }
        rejectedSectionsReason += reason;
        ReportDynamicConfigError(
            TStringBuilder()
            << reason
            << ". The rejected section uses its previously accepted dynamic "
               "configuration, if present, or static configuration otherwise. "
               "Any retained dynamic values are kept only in memory. Fix or "
               "roll back the invalid configuration before restarting NBS.");
    }
    return rejectedSectionsReason;
}

class TConfigsManagerActor final
    : public TActorBootstrapped<TConfigsManagerActor>
{
public:
    explicit TConfigsManagerActor(TConfigsManagerArgs args);

    void Bootstrap(const TActorContext& ctx);

private:
    // Published Blockstore configuration; non-null and written only by this
    // actor after startup.
    const TBlockstoreConfigHolderPtr ConfigHolder;

    // Static configuration saved before CMS, including CLI overrides.
    // Every update is applied to this unchanged configuration.
    const NProto::TBlockstoreConfig StaticConfig;

    // Raw values fixed at node startup; owned independently of publications
    // and shared ICB controls, and never replaced by a runtime notification.
    const NProto::TBlockstoreConfig StartupConfig;

    // Last accepted PrivateDatabaseConfig after section preparation and before
    // normalization or merging; empty without a dynamic source.
    NProto::TBlockstoreConfig DynamicConfig;

    // Diagnostics from preparing the last accepted dynamic source.
    NConfig::TConfigPreparationDiagnostics
        DynamicConfigPreparationDiagnostics;

    // Diagnostics from normalizing and filtering the current configuration.
    // Preserve them when source preparation produces the same configuration
    // with different skipped input elements.
    NConfig::TConfigPreparationDiagnostics RuntimePreparationDiagnostics;

    // Monitoring metadata owned by the renderer and changed only by this actor.
    TBlockstoreConfigRenderer ConfigRenderer;

    // Live storage configuration reused by every publication and updated
    // in runtime; non-null.
    const NStorage::TStorageConfigMutablePtr LiveStorageConfig;

    // ConfigsDispatcher actor; zero selects the node-local service.
    const TActorId ConfigsDispatcherId;

    // Cookie of the first dispatcher notification, even if it is rejected.
    // Empty until the first notification. Use it to preserve the startup label
    // and time when that notification is repeated.
    std::optional<ui64> StartupDeliveryCookie;

    // Local recipients of publication notices; consumers remove their own
    // subscriptions before stopping.
    THashSet<TActorId> Subscribers;

    STFUNC(StateWork);

    // Capture the startup source, diagnostics, and section rejection reasons.
    void InitRenderer(
        TString startupRejectedSectionsReason,
        NConfig::TConfigPreparationDiagnostics
            initialDynamicConfigNormalizationDiagnostics);

    // Initialize monitoring time and register the configuration page.
    void InitMonitoring(const TActorContext& ctx);

    // Remember the first delivery cookie before parsing its payload.
    void RememberStartupDelivery(ui64 cookie);

    // Record an unchanged delivery, preserving startup time for the first
    // cookie.
    void UpdateRendererOnUnchangedConfig(
        const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
        const TActorContext& ctx,
        TString rejectedSectionsReason,
        bool preparationDiagnosticsChanged);

    // Record a published runtime configuration and its preparation diagnostics.
    void UpdateRendererOnAppliedConfig(
        const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
        const TActorContext& ctx,
        TString rejectedSectionsReason,
        NConfig::TConfigPreparationDiagnostics diagnostics);

    // Report a rejected runtime update with its reason and the restart risk.
    void ReportConfigUpdateError(
        const TString& reason,
        bool rollbackShallHelp);

    // Register the read-only configuration page when monitoring is available.
    void RegisterPages(const TActorContext& ctx);

    // Reply with the sources and the current publication, including live ICB.
    void Handle(const NMon::TEvHttpInfo::TPtr& ev, const TActorContext& ctx);

    // Register one recipient and send an initial notice on every request.
    void Handle(
        const TEvConfigsManager::TEvSetConfigSubscriptionRequest::TPtr& ev,
        const TActorContext& ctx);

    // Remove the selected recipient and confirm even an already absent entry.
    void Handle(
        const TEvConfigsManager::TEvRemoveConfigSubscriptionRequest::TPtr& ev,
        const TActorContext& ctx);

    // Remove a subscriber when delivery confirms that its actor no longer
    // exists.
    void Handle(const TEvents::TEvUndelivered::TPtr& ev);

    // Process new config from ConfigsDispatcher
    void Handle(
        const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
        const TActorContext& ctx);

    // Send ConfigNotificationResponse to ConfigsDispatcher
    void ReplyConfigNotificationResponse(
        const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TConfigsManagerActor::TConfigsManagerActor(TConfigsManagerArgs args)
    : ConfigHolder(std::move(args.ConfigHolder))
    , StaticConfig(std::move(args.StaticConfig))
    , StartupConfig(std::move(args.StartupConfig))
    , DynamicConfig(std::move(args.InitialDynamicConfig))
    , DynamicConfigPreparationDiagnostics(
          std::move(args.InitialDynamicConfigPreparationDiagnostics))
    , LiveStorageConfig(std::move(args.LiveStorageConfig))
    , ConfigsDispatcherId(args.ConfigsDispatcherId)
{
    InitRenderer(
        std::move(args.StartupRejectedSectionsReason),
        std::move(args.InitialDynamicConfigNormalizationDiagnostics));
}

void TConfigsManagerActor::Bootstrap(const TActorContext& ctx)
{
    InitMonitoring(ctx);

    ctx.Send(
        ConfigsDispatcherId ? ConfigsDispatcherId
                            : MakeConfigsDispatcherID(ctx.SelfID.NodeId()),
        new TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(
            PrivateDatabaseConfigKind,
            ctx.SelfID));

    Become(&TThis::StateWork);
}

STFUNC(TConfigsManagerActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvConfigsManager::TEvSetConfigSubscriptionRequest, Handle);
        HFunc(TEvConfigsManager::TEvRemoveConfigSubscriptionRequest, Handle);
        HFunc(TEvConsole::TEvConfigNotificationRequest, Handle);
        HFunc(NMon::TEvHttpInfo, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);
        IgnoreFunc(TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::CONFIGS_MANAGER,
                __PRETTY_FUNCTION__);
            break;
    }
}

void TConfigsManagerActor::InitRenderer(
    TString startupRejectedSectionsReason,
    NConfig::TConfigPreparationDiagnostics
        initialDynamicConfigNormalizationDiagnostics)
{
    // Preserve the accepted startup source before runtime updates replace it.
    ConfigRenderer.Data.StartupDynamicConfig = DynamicConfig;
    ConfigRenderer.Data.DynamicConfigPresent =
        HasKnownFields(DynamicConfig);

    // Preserve startup diagnostics until a runtime configuration is published.
    ConfigRenderer.Data.StartupDynamicConfigPreparationDiagnostics =
        std::move(initialDynamicConfigNormalizationDiagnostics);
    RuntimePreparationDiagnostics =
        ConfigRenderer.Data.StartupDynamicConfigPreparationDiagnostics;
    ConfigRenderer.Data.StartupDynamicConfigPreparationDiagnostics.Append(
        DynamicConfigPreparationDiagnostics);
    ConfigRenderer.Data.CurrentConfigPreparationDiagnostics =
        ConfigRenderer.Data.StartupDynamicConfigPreparationDiagnostics;

    // Show section rejections already reported by bootstrap.
    ConfigRenderer.Data.RejectedSectionsReason =
        std::move(startupRejectedSectionsReason);
    if (ConfigRenderer.Data.RejectedSectionsReason) {
        ConfigRenderer.Data.UpdateStatus =
            EConfigUpdateStatus::StartupPartiallyApplied;
    }
}

void TConfigsManagerActor::InitMonitoring(const TActorContext& ctx)
{
    // Initialize startup time even when no monitoring service is available.
    ConfigRenderer.Data.LastUpdateTime = ctx.Now();
    RegisterPages(ctx);
}

void TConfigsManagerActor::RememberStartupDelivery(ui64 cookie)
{
    if (!StartupDeliveryCookie) {
        StartupDeliveryCookie = cookie;
    }
}

void TConfigsManagerActor::UpdateRendererOnUnchangedConfig(
    const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
    const TActorContext& ctx,
    TString rejectedSectionsReason,
    bool preparationDiagnosticsChanged)
{
    // Preserve accepted runtime diagnostics for unchanged deliveries.
    const TEvConsole::TEvConfigNotificationRequest* request = ev->Get();
    ConfigRenderer.Data.DynamicConfigPresent =
        request->OpaqueConfigs.contains(PrivateDatabaseConfigKind);

    // Preserve section rejection diagnostics even when the dynamic
    // configuration is unchanged.
    // If no sections are rejected, treat an identical first delivery as
    // startup even if the CMS version is newer: the label describes
    // the configuration values applied at startup.
    const bool isStartupDelivery =
        !preparationDiagnosticsChanged &&
        (ConfigRenderer.Data.UpdateStatus == EConfigUpdateStatus::Startup ||
         ConfigRenderer.Data.UpdateStatus ==
             EConfigUpdateStatus::StartupPartiallyApplied) &&
        ev->Cookie == *StartupDeliveryCookie;
    const bool hasRejectedSections = !rejectedSectionsReason.empty();
    if (isStartupDelivery) {
        ConfigRenderer.Data.UpdateStatus =
            hasRejectedSections
                ? EConfigUpdateStatus::StartupPartiallyApplied
                : EConfigUpdateStatus::Startup;
    } else {
        ConfigRenderer.Data.LastUpdateTime = ctx.Now();
        ConfigRenderer.Data.UpdateStatus =
            hasRejectedSections
                ? EConfigUpdateStatus::RuntimePartiallyApplied
                : EConfigUpdateStatus::RuntimeUnchanged;
    }
    ConfigRenderer.Data.RejectedSectionsReason =
        std::move(rejectedSectionsReason);
    ConfigRenderer.Data.RejectedUpdateReason.clear();
}

void TConfigsManagerActor::UpdateRendererOnAppliedConfig(
    const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
    const TActorContext& ctx,
    TString rejectedSectionsReason,
    NConfig::TConfigPreparationDiagnostics diagnostics)
{
    const TEvConsole::TEvConfigNotificationRequest* request = ev->Get();
    ConfigRenderer.Data.DynamicConfigPresent =
        request->OpaqueConfigs.contains(PrivateDatabaseConfigKind);
    ConfigRenderer.Data.LastUpdateTime = ctx.Now();
    ConfigRenderer.Data.UpdateStatus =
        !rejectedSectionsReason.empty()
            ? EConfigUpdateStatus::RuntimePartiallyApplied
            : EConfigUpdateStatus::Runtime;
    ConfigRenderer.Data.RejectedSectionsReason =
        std::move(rejectedSectionsReason);
    ConfigRenderer.Data.RejectedUpdateReason.clear();
    ConfigRenderer.Data.CurrentConfigPreparationDiagnostics =
        std::move(diagnostics);
    LogIgnoredDynamicFields(
        ctx,
        ConfigRenderer.Data.CurrentConfigPreparationDiagnostics);
}

void TConfigsManagerActor::ReportConfigUpdateError(
    const TString& reason,
    bool rollbackShallHelp)
{
    ConfigRenderer.Data.RejectedUpdateReason = reason;
    ReportDynamicConfigError(
        TStringBuilder()
        << reason
        << ". Keeping the last successfully applied configuration. "
           "The update is not accepted. "
        << (rollbackShallHelp
                ? ("Fix or roll back the cluster configuration before "
                   "restarting nodes: the previous correct dynamic "
                   "configuration is kept only in memory and will be lost "
                   "after a restart.")
                : ""));
}

void TConfigsManagerActor::RegisterPages(const TActorContext& ctx)
{
    TMon* mon = NKikimr::AppData(ctx)->Mon;
    if (!mon) {
        return;
    }

    NMonitoring::TIndexMonPage* rootPage =
        mon->RegisterIndexPage("blockstore", "BlockStore");
    mon->RegisterActorPage(
        rootPage,
        "configs_manager",
        "ConfigsManager",
        false,
        ctx.ActorSystem(),
        SelfId());
}

void TConfigsManagerActor::Handle(
    const NMon::TEvHttpInfo::TPtr& ev,
    const TActorContext& ctx)
{
    TString html = ConfigRenderer.RenderHtml(
        *ConfigHolder->Get(),
        StaticConfig,
        DynamicConfig);

    ctx.Send(
        ev->Sender,
        new NMon::TEvHttpInfoRes(std::move(html)),
        0,
        ev->Cookie);
}

void TConfigsManagerActor::Handle(
    const TEvConfigsManager::TEvSetConfigSubscriptionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const TEvConfigsManager::TEvSetConfigSubscriptionRequest* request =
        ev->Get();
    const TActorId subscriber =
        request->Subscriber ? request->Subscriber : ev->Sender;
    Subscribers.insert(subscriber);

    const IBlockstoreConfigPtr config = ConfigHolder->Get();

    // Confirm registration to the requester, then initialize the recipient
    // even when another actor requested the subscription on its behalf.
    ctx.Send(
        ev->Sender,
        new TEvConfigsManager::TEvSetConfigSubscriptionResponse(),
        0,
        ev->Cookie);
    ctx.Send(
        subscriber,
        new TEvConfigsManager::TEvConfigChanged(config),
        IEventHandle::FlagTrackDelivery);
}

void TConfigsManagerActor::Handle(
    const TEvConfigsManager::TEvRemoveConfigSubscriptionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const TEvConfigsManager::TEvRemoveConfigSubscriptionRequest* request =
        ev->Get();
    const TActorId subscriber =
        request->Subscriber ? request->Subscriber : ev->Sender;

    Subscribers.erase(subscriber);

    ctx.Send(
        ev->Sender,
        new TEvConfigsManager::TEvRemoveConfigSubscriptionResponse(),
        0,
        ev->Cookie);
}

void TConfigsManagerActor::Handle(const TEvents::TEvUndelivered::TPtr& ev)
{
    const TEvents::TEvUndelivered* message = ev->Get();
    if (message->SourceType == TEvConfigsManager::TEvConfigChanged::EventType &&
        message->Reason == TEvents::TEvUndelivered::ReasonActorUnknown)
    {
        Subscribers.erase(ev->Sender);
    }
}

void TConfigsManagerActor::Handle(
    const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
    const TActorContext& ctx)
{
    LOG_INFO_S(
        ctx,
        TBlockStoreComponents::CONFIGS_MANAGER,
        "Received YAML configuration from ConfigsDispatcher");

    const TEvConsole::TEvConfigNotificationRequest* request = ev->Get();

    // Remember the first delivery cookie even if parsing or preparation fails.
    RememberStartupDelivery(ev->Cookie);

    NProto::TBlockstoreConfig newDynamicConfig;
    NConfig::TConfigPreparationDiagnostics diagnostics;
    NConfig::TConfigPreparationDiagnostics runtimeDiagnostics;
    IBlockstoreConfigMutablePtr newConfig;
    TConfigSectionsUpdateReport report;
    TString rejectedSectionsReason;

    // Prepare the complete update before changing the publication or live
    // controls, so an exception leaves the last accepted state intact.
    try {
        if (auto it = request->OpaqueConfigs.find(PrivateDatabaseConfigKind);
            it != request->OpaqueConfigs.end())
        {
            const auto& payload = it->second;

            if (!payload) {
                ReportConfigUpdateError(
                    "Internal error: received a null PrivateDatabaseConfig "
                    "payload from ConfigsDispatcher",
                    /*rollbackShallHelp=*/false);
                return;
            }

            auto [config, error] = ExtractBlockstoreConfig(*payload);
            if (HasError(error)) {
                ReportConfigUpdateError(
                    error.GetMessage(),
                    /*rollbackShallHelp=*/error.GetCode() == E_ARGUMENT);
                return;
            }

            report = PrepareDynamicConfigSectionsUpdate(
                config,
                &DynamicConfig,
                DynamicConfigPreparationDiagnostics);
            newDynamicConfig = std::move(config);
        }

        if (google::protobuf::util::MessageDifferencer::Equals(
                newDynamicConfig,
                DynamicConfig))
        {
            // Update skipped-element diagnostics even when preparation produces
            // the same configuration and no new publication is needed.
            const bool preparationDiagnosticsChanged =
                report.Diagnostics != DynamicConfigPreparationDiagnostics;
            if (preparationDiagnosticsChanged) {
                diagnostics = RuntimePreparationDiagnostics;
                diagnostics.Append(report.Diagnostics);
            }
            LOG_INFO_S(
                ctx,
                TBlockStoreComponents::CONFIGS_MANAGER,
                "PrivateDatabaseConfig is unchanged; skipping publication");

            rejectedSectionsReason = ReportConfigSectionsIssues(report, ctx);

            UpdateRendererOnUnchangedConfig(
                ev,
                ctx,
                std::move(rejectedSectionsReason),
                preparationDiagnosticsChanged);
            if (preparationDiagnosticsChanged) {
                DynamicConfigPreparationDiagnostics =
                    std::move(report.Diagnostics);
                ConfigRenderer.Data.CurrentConfigPreparationDiagnostics =
                    std::move(diagnostics);
            }

            ReplyConfigNotificationResponse(ev, ctx);

            return;
        }
    } catch (...) {
        ReportConfigUpdateError(
            TStringBuilder()
                << "Failed to process PrivateDatabaseConfig notification: "
                << CurrentExceptionMessage(),
            /*rollbackShallHelp=*/false);
        return;
    }

    try {
        const IBlockstoreConfigPtr currentConfig = ConfigHolder->Get();
        newConfig = MakeRuntimeBlockstoreConfig(
            StaticConfig,
            StartupConfig,
            newDynamicConfig,
            LiveStorageConfig,
            GetBlockstoreConfigExtraParameters(*currentConfig),
            diagnostics);
        runtimeDiagnostics = diagnostics;
        diagnostics.Append(report.Diagnostics);
        rejectedSectionsReason = ReportConfigSectionsIssues(report, ctx);

        const auto& storageConfig = newConfig->GetStorageConfig();
        // Preserve LiveStorageConfig consistency on subconfigs update.
        LiveStorageConfig->SetRwStorageAndFeaturesConfig(
            *storageConfig->GetStorageConfigProto(),
            storageConfig->GetFeaturesConfig());
    } catch (...) {
        ReportConfigUpdateError(
            TStringBuilder()
                << "Failed to apply dynamic PrivateDatabaseConfig: "
                << CurrentExceptionMessage(),
            /*rollbackShallHelp=*/true);
        return;
    }

    // Publish before notifying consumers and acknowledging the dispatcher
    // so the new configuration is already available to readers.
    LiveStorageConfig->UpdateControlsDefaults();

    ConfigHolder->Set(newConfig);
    DynamicConfig = std::move(newDynamicConfig);
    DynamicConfigPreparationDiagnostics = std::move(report.Diagnostics);
    RuntimePreparationDiagnostics = std::move(runtimeDiagnostics);

    UpdateRendererOnAppliedConfig(
        ev,
        ctx,
        std::move(rejectedSectionsReason),
        std::move(diagnostics));

    LOG_INFO_S(
        ctx,
        TBlockStoreComponents::CONFIGS_MANAGER,
        (report.HasRejectedSections()
             ? "Partially accepted PrivateDatabaseConfig"
             : (HasKnownFields(DynamicConfig)
                    ? "Accepted PrivateDatabaseConfig"
                    : "Reset PrivateDatabaseConfig")));

    // Do not wait for consumers: they process the snapshot carried by each
    // notification at their safe point.
    for (const TActorId& subscriber: Subscribers) {
        ctx.Send(
            subscriber,
            new TEvConfigsManager::TEvConfigChanged(newConfig),
            IEventHandle::FlagTrackDelivery);
    }

    ReplyConfigNotificationResponse(ev, ctx);
}

void TConfigsManagerActor::ReplyConfigNotificationResponse(
    const TEvConsole::TEvConfigNotificationRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const TEvConsole::TEvConfigNotificationRequest* request = ev->Get();
    ctx.Send(
        ev->Sender,
        new TEvConsole::TEvConfigNotificationResponse(request->Record),
        0,
        ev->Cookie);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NActors::IActor* CreateConfigsManager(TConfigsManagerArgs args)
{
    return new TConfigsManagerActor(std::move(args));
}

}   // namespace NCloud::NBlockStore
