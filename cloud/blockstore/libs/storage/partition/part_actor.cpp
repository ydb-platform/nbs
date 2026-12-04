#include "part_actor.h"

#include "fresh_blocks_companion_client.h"
#include "io_companion_client.h"

#include <cloud/blockstore/libs/diagnostics/block_digest.h>
#include <cloud/blockstore/libs/diagnostics/critical_events.h>
#include <cloud/blockstore/libs/storage/api/fresh_blocks_writer.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/forward_helpers.h>
#include <cloud/blockstore/libs/storage/partition_common/actor_base_disk_keep_alive.h>
#include <cloud/blockstore/libs/storage/partition_common/blob_compressor.h>

#include <cloud/storage/core/libs/api/hive_proxy.h>
#include <cloud/storage/core/libs/common/format.h>
#include <cloud/storage/core/libs/common/verify.h>

#include <contrib/ydb/core/base/tablet_pipe.h>
#include <contrib/ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <contrib/ydb/core/mind/local.h>
#include <contrib/ydb/core/node_whiteboard/node_whiteboard.h>
#include <contrib/ydb/core/tablet/tablet_counters_aggregator.h>

namespace NCloud::NBlockStore::NStorage::NPartition {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NNodeWhiteboard;
using namespace NKikimr::NTabletFlatExecutor;

using namespace NCloud::NStorage;

////////////////////////////////////////////////////////////////////////////////

static constexpr TDuration YellowStateUpdateInterval = TDuration::Seconds(15);
static constexpr TDuration BackpressureReportSendInterval = TDuration::Seconds(5);

////////////////////////////////////////////////////////////////////////////////

const TPartitionActor::TStateInfo TPartitionActor::States[STATE_MAX] = {
    { "Boot",   (IActor::TReceiveFunc)&TPartitionActor::StateBoot   },
    { "Init",   (IActor::TReceiveFunc)&TPartitionActor::StateInit   },
    { "Work",   (IActor::TReceiveFunc)&TPartitionActor::StateWork   },
    { "Zombie", (IActor::TReceiveFunc)&TPartitionActor::StateZombie },
};

const TString PartitionTransactions[] = {
#define TRANSACTION_NAME(name, ...) #name,
    BLOCKSTORE_PARTITION_TRANSACTIONS(TRANSACTION_NAME)
#undef TRANSACTION_NAME
        "Total",
};

TPartitionActor::TPartitionActor(
    const TActorId& owner,
    TTabletStorageInfoPtr storage,
    TStorageConfigPtr config,
    TDiagnosticsConfigPtr diagnosticsConfig,
    IProfileLogPtr profileLog,
    IBlockDigestGeneratorPtr blockDigestGenerator,
    NProto::TPartitionConfig partitionConfig,
    EStorageAccessMode storageAccessMode,
    ui32 partitionIndex,
    ui32 siblingCount,
    const TActorId& volumeActorId,
    ui64 volumeTabletId)
    : TActor(&TThis::StateBoot)
    , TTabletBase(owner, std::move(storage), &TransactionTimeTracker)
    , Config(std::move(config))
    , PartitionConfig(std::move(partitionConfig))
    , FreshBlocksWriterEnabled(
          Config->GetFreshBlocksWriterEnabled() ||
          Config->IsFreshBlocksWriterFeatureEnabled(
              PartitionConfig.GetCloudId(),
              PartitionConfig.GetFolderId(),
              PartitionConfig.GetDiskId()))
    , FlushThresholds(BuildFlushThresholds(*Config, PartitionConfig))
    , VolumeLabels(MakeVolumeLabels(
          PartitionConfig.GetDiskId(),
          PartitionConfig.GetCloudId(),
          PartitionConfig.GetFolderId()))
    , DiagnosticsConfig(std::move(diagnosticsConfig))
    , ProfileLog(std::move(profileLog))
    , BlockDigestGenerator(std::move(blockDigestGenerator))
    , StorageAccessMode(storageAccessMode)
    , SiblingCount(siblingCount)
    , VolumeActorId(volumeActorId)
    , ChannelHistorySize(CalcChannelHistorySize())
    , VolumeTabletId(volumeTabletId)
    , LogTitle(
          StartTime,
          TLogTitle::TPartition{
              .TabletId = TabletID(),
              .DiskId = PartitionConfig.GetDiskId(),
              .PartitionIndex = partitionIndex,
              .PartitionCount = siblingCount})
    , TransactionTimeTracker(PartitionTransactions)
{
    SharedState = std::make_shared<TPartitionThreadSafeState>(
        PartitionConfig.GetDiskId(),
        TabletID());
    const auto codec =
        ParseCompressionCodec(Config->GetBlobCompressionCodec());
    // An unsupported codec disables write compression and estimation.
    if (HasError(codec.GetError())) {
        ReportInvalidBlobCompressionCodec(
            FormatError(codec.GetError()),
            {{"disk", PartitionConfig.GetDiskId()}});
        return;
    }

    if (IsMergedBlobsCompressionEnabled()) {
        auto compressor = TBlobCompressor::Create(
            codec.GetResult(),
            TBlobCompressor::TCompressionConfig{
                PartitionConfig.GetBlockSize(),
                Config->GetMergedBlobsCompressionChunkSize(),
                Config->GetHugeBlobSlotSizes(),
                static_cast<ui32>(NKikimr::TDiskBlob::GetBlobHeaderSize(
                    NKikimr::EBlobHeaderMode::OLD_HEADER)),
                Config->GetMinHugeBlobPartSizeHDD(),
                Config->GetMinHugeBlobPartSizeSSD(),
                Config->GetMergedBlobsCompressionMinSavingsPercent()});
        if (HasError(compressor.GetError())) {
            ReportInvalidBlobCompressionSettings(
                FormatError(compressor.GetError()),
                {{"disk", PartitionConfig.GetDiskId()}});
        } else {
            BlobCompressor = compressor.ExtractResult();
        }
    }

    if (Config->GetBlobCompressionRate()) {
        auto metrics = TBlobCompressionMetrics::Create(
            codec.GetResult(),
            TBlobCompressionMetrics::TConfig{
                .CompressionRate = Config->GetBlobCompressionRate(),
                .BlockSize = PartitionConfig.GetBlockSize(),
                .ChunkSizes = DiagnosticsConfig->GetBlobCompressionChunkSizes(),
                .PartCounters = SharedState->GetPartCounters()});
        if (HasError(metrics.GetError())) {
            ReportInvalidBlobCompressionSettings(
                FormatError(metrics.GetError()),
                {{"disk", PartitionConfig.GetDiskId()}});
        } else {
            BlobCompressionMetrics = metrics.ExtractResult();
        }
    }
}

TPartitionActor::~TPartitionActor()
{
    ReleaseTransactions();
}

TString TPartitionActor::GetStateName(ui32 state)
{
    if (state < STATE_MAX) {
        return States[state].Name;
    }
    return "<unknown>";
}

void TPartitionActor::Enqueue(STFUNC_SIG)
{
    ALOG_ERROR(TBlockStoreComponents::PARTITION,
        "[" << TabletID() << "]"
        << " IGNORING message type# " << ev->GetTypeRewrite()
        << " from Sender# " << ToString(ev->Sender)
        << " in StateBoot");
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::DefaultSignalTabletActive(const TActorContext& ctx)
{
    Y_UNUSED(ctx); // postpone until LoadState transaction completes
}

void TPartitionActor::Activate(const TActorContext& ctx)
{
    BecomeAux(ctx, STATE_WORK);

    // allow pipes to connect
    SignalTabletActive(ctx);

    // resend pending requests
    SendPendingRequests(ctx, PendingRequests);

    // TODO: it is too expensive for huge volumes
    //State->CollectGarbageHardRequested = true;
    EnqueueCollectGarbageIfNeeded(ctx);

    EnqueueFlushIfNeeded(ctx);
    EnqueueCompactionIfNeeded(ctx);
    EnqueueCleanupIfNeeded(ctx);
    EnqueueAddConfirmedBlobsIfNeeded(ctx);

    State->FinishLoadState();
    ProcessTidyUp(ctx);

    ctx.Schedule(
        Config->GetResourceMetricsUpdateInterval(),
        std::make_unique<TEvPartitionPrivate::TEvUpdateResourceMetrics>()
            .release());

    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s State initialization finished",
        LogTitle.GetWithTime().c_str());
}

void TPartitionActor::Suicide(const TActorContext& ctx)
{
    NCloud::Send<TEvents::TEvPoisonPill>(ctx, Tablet());
    BecomeAux(ctx, STATE_ZOMBIE);
}

void TPartitionActor::BecomeAux(const TActorContext& ctx, EState state)
{
    Y_ABORT_UNLESS(state < STATE_MAX);

    Become(States[state].Func);
    CurrentState = state;

    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Switched to state %s (system: %s, user: %s, executor: %s)",
        LogTitle.GetWithTime().c_str(),
        States[state].Name.c_str(),
        ToString(Tablet()).c_str(),
        ToString(SelfId()).Quote().c_str(),
        ToString(ExecutorID()).Quote().c_str());

    ReportTabletState(ctx);
}

void TPartitionActor::ReportTabletState(const TActorContext& ctx)
{
    auto service = MakeNodeWhiteboardServiceId(SelfId().NodeId());

    auto request = std::make_unique<TEvWhiteboard::TEvTabletStateUpdate>(
        TabletID(),
        CurrentState);

    NCloud::Send(ctx, service, std::move(request));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::RegisterCounters(const TActorContext& ctx)
{
    if (!Counters) {
        auto counters = CreatePartitionCounters();

        // LAME: ownership transferred to executor
        Counters = counters.get();
        Executor()->RegisterExternalTabletCounters(counters.release());

        // only aggregated statistics will be reported by default
        // (you can always turn on per-tablet statistics on monitoring page)
        // TabletCountersAddTablet(TabletID(), ctx);

        ScheduleCountersUpdate(ctx);
    }

    if (!PartCounters) {
        PartCounters = CreatePartitionDiskCounters(
            EPublishingPolicy::Repl,
            *DiagnosticsConfig);
        SharedState->PartCounters.Swap(CreatePartitionDiskCounters(
            EPublishingPolicy::Repl,
            *DiagnosticsConfig));
    }
}

void TPartitionActor::ScheduleCountersUpdate(const TActorContext& ctx)
{
    if (!UpdateCountersScheduled) {
        ctx.Schedule(UpdateCountersInterval,
            new TEvPartitionPrivate::TEvUpdateCounters());
        UpdateCountersScheduled = true;
    }
}

void TPartitionActor::UpdateCounters(const TActorContext& ctx)
{
    if (!Counters || !PartCounters || !State) {
        return;
    }

    State->UpdateWithThreadSafeStats(SharedState->PartStats);
    const auto& stats = State->GetStats();

#define BLOCKSTORE_PARTITION_UPDATE_COUNTER(name, category, ...)              \
    {                                                                         \
        auto& counter =                                                       \
            Counters->Cumulative()                                            \
                [TPartitionCounters::CUMULATIVE_COUNTER_##category##_##name]; \
        ui64 value = stats.Get##category##Counters().Get##name();             \
        Y_DEBUG_ABORT_UNLESS(value >= counter.Get());                         \
        if (value < counter.Get()) {                                          \
            ReportCounterUpdateRace(                                          \
                {{"disk", PartitionConfig.GetDiskId()},                       \
                 {"category", TString(#category)},                            \
                 {"counter", TString(#name)}});                               \
            LOG_ERROR(                                                        \
                ctx,                                                          \
                TBlockStoreComponents::PARTITION,                             \
                "%s VERIFY violation %lu < %lu for counter %s::%s",           \
                LogTitle.GetWithTime().c_str(),                               \
                value,                                                        \
                counter.Get(),                                                \
                #category,                                                    \
                #name);                                                       \
        }                                                                     \
        counter.Increment(value - counter.Get());                             \
    }                                                                         \
    // BLOCKSTORE_PARTITION_UPDATE_COUNTER

    BLOCKSTORE_PARTITION_IO_COUNTERS(BLOCKSTORE_PARTITION_UPDATE_COUNTER)

#undef BLOCKSTORE_PARTITION_UPDATE_COUNTER

    // Send counters to service only when we use push scheme
    if (!Config->GetUsePullSchemeForVolumeStatistics()) {
        SendStatsToService(ctx);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::ScheduleYellowStateUpdate(const TActorContext& ctx)
{
    if (!UpdateYellowStateScheduled) {
        ctx.Schedule(
            YellowStateUpdateInterval,
            new TEvPartitionPrivate::TEvUpdateYellowState());
        UpdateYellowStateScheduled = true;
    }
}

void TPartitionActor::UpdateYellowState(const TActorContext& ctx)
{
    ctx.Register(CreateTabletDSChecker(SelfId(), Info()));
}

void TPartitionActor::ReassignChannelsIfNeeded(const NActors::TActorContext& ctx)
{
    const auto timeout = Config->GetReassignRequestRetryTimeout();

    if (ReassignRequestSentTs.GetValue()
            && ReassignRequestSentTs + timeout >= ctx.Now())
    {
        return;
    }

    auto channels = State->GetChannelsToReassign();

    if (channels.empty()) {
        return;
    }

    if (ReassignRequestSentTs.GetValue()) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Retrying reassign request %s",
            LogTitle.GetWithTime().c_str(),
            FormatDuration(timeout).c_str());
    }

    TStringBuilder sb;
    {
        for (const ui32 channel: channels) {
            if (sb.size()) {
                sb << ", ";
            }

            sb << channel;
        }

        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Reassign request sent for channels: %s",
            LogTitle.GetWithTime().c_str(),
            sb.c_str());
    }

    NCloud::Send<TEvHiveProxy::TEvReassignTabletRequest>(
        ctx,
        MakeHiveProxyServiceId(),
        0,  // cookie
        TabletID(),
        std::move(channels));

    ReportReassignTablet(
        VolumeLabels,
        "Reassign request sent",
        TCritEventParams{{"tablet_id", TabletID()}, {"channels", sb}});
    ReassignRequestSentTs = ctx.Now();
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::OnRenderAppHtmlPage(
    NMon::TEvRemoteHttpInfo::TPtr ev,
    const TActorContext& ctx)
{
    if (!Executor() || !Executor()->GetStats().IsActive) {
        return false;
    }

    if (ev) {
        HandleHttpInfo(ev, ctx);
    }
    return true;
}

void TPartitionActor::OnActivateExecutor(const TActorContext& ctx)
{
    LogTitle.SetGeneration(Executor()->Generation());

    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Activated executor",
        LogTitle.GetWithTime().c_str());

    BecomeAux(ctx, STATE_INIT);

    RegisterCounters(ctx);

    ctx.Schedule(BackpressureReportSendInterval,
        new TEvPartitionPrivate::TEvSendBackpressureReport());

    if (!Executor()->GetStats().IsFollower()) {
        ExecuteTx(ctx, CreateTx<TInitSchema>(PartitionConfig.GetBlocksCount()));
    }
}

void TPartitionActor::OnDetach(const TActorContext& ctx)
{
    Counters = nullptr;

    BeforeDie(ctx);
    Die(ctx);
}

void TPartitionActor::OnTabletDead(
    TEvTablet::TEvTabletDead::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    BeforeDie(ctx);
    Die(ctx);
}

void TPartitionActor::BeforeDie(const TActorContext& ctx)
{
    ClearBaseDiskIdToTabletIdMapping(ctx);
    TerminateTransactions(ctx);
    KillActors(ctx);
    ClearWriteQueue(ctx);
    CancelPendingRequests(ctx, PendingRequests);

    for (const auto& poisonPill: PendingPoisonPills) {
        NCloud::Reply(
            ctx,
            *poisonPill,
            std::make_unique<TEvents::TEvPoisonTaken>());
    }

    if (FreshBlocksWriter) {
        // Fast die for FreshBlocksWriter
        NCloud::Send(
            ctx,
            FreshBlocksWriter,
            std::make_unique<TEvents::TEvPoisonPill>());
    }
}

void TPartitionActor::KillActors(const TActorContext& ctx)
{
    for (const auto& actor: Actors.GetActors()) {
        NCloud::Send<TEvents::TEvPoisonPill>(ctx, actor);
    }

    if (FreshBlocksCompanion) {
        FreshBlocksCompanion->KillActors(ctx);
    }
    if (IOCompanion) {
        IOCompanion->KillActors(ctx);
    }

    if (BaseDiskKeepAliveActorId) {
        NCloud::Send<TEvents::TEvPoisonPill>(ctx, BaseDiskKeepAliveActorId);
        BaseDiskKeepAliveActorId = {};
    }
}

void TPartitionActor::AddTransaction(
    TRequestInfo& requestInfo,
    TRequestInfo::TCancelRoutine cancelRoutine)
{
    requestInfo.CancelRoutine = cancelRoutine;

    requestInfo.Ref();

    STORAGE_VERIFY(
        requestInfo.Empty(),
        TWellKnownEntityTypes::TABLET,
        TabletID());

    ActiveTransactions.PushBack(&requestInfo);
}

void TPartitionActor::RemoveTransaction(TRequestInfo& requestInfo)
{
    STORAGE_VERIFY(
        !requestInfo.Empty(),
        TWellKnownEntityTypes::TABLET,
        TabletID());

    requestInfo.Unlink();

    STORAGE_VERIFY(
        requestInfo.RefCount() > 1,
        TWellKnownEntityTypes::TABLET,
        TabletID());
    requestInfo.UnRef();
}

void TPartitionActor::TerminateTransactions(const TActorContext& ctx)
{
    while (ActiveTransactions) {
        TRequestInfo* requestInfo = ActiveTransactions.PopFront();
        STORAGE_VERIFY(
            requestInfo->RefCount() >= 1,
            TWellKnownEntityTypes::TABLET,
            TabletID());
        requestInfo->CancelRequest(ctx);
        requestInfo->UnRef();
    }
}

void TPartitionActor::ReleaseTransactions()
{
    while (ActiveTransactions) {
        TRequestInfo* requestInfo = ActiveTransactions.PopFront();
        STORAGE_VERIFY(
            requestInfo->RefCount() >= 1,
            TWellKnownEntityTypes::TABLET,
            TabletID());
        requestInfo->UnRef();
    }
}

////////////////////////////////////////////////////////////////////////////////

ui64 TPartitionActor::CalcChannelHistorySize() const
{
    ui64 sum = 0;
    for (const auto& ch: Info()->Channels) {
        sum += ch.History.size();
    }
    return sum;
}

NKikimr::NMetrics::TResourceMetrics* TPartitionActor::GetResourceMetrics()
{
    return Executor()->GetResourceMetrics();
}

void TPartitionActor::UpdateWriteThroughput(
    const TInstant& now,
    const NKikimr::NMetrics::TChannel& channel,
    const NKikimr::NMetrics::TGroupId& group,
    ui64 value)
{
    GetResourceMetrics()->WriteThroughput[std::make_pair(channel, group)].Increment(value, now);
    GetResourceMetrics()->WriteIops[std::make_pair(channel, group)].Increment(1, now);
}

void TPartitionActor::UpdateReadThroughput(
    const TInstant& now,
    const NKikimr::NMetrics::TChannel& channel,
    const NKikimr::NMetrics::TGroupId& group,
    ui64 value,
    bool isOverlayDisk)
{
    if (isOverlayDisk) {
        const TString& overlayKind = Config->GetCommonOverlayPrefixPoolKind();
        auto& tabletOps = OverlayMetrics.PoolKind2TabletOps
            [overlayKind][std::make_pair(channel, group)];
        tabletOps.ReadOperations.ByteCount += value;
        tabletOps.ReadOperations.Iops += 1;
    } else {
        const auto metricsKey = std::make_pair(channel, group);

        GetResourceMetrics()->ReadThroughput[metricsKey].Increment(value, now);
        GetResourceMetrics()->ReadIops[metricsKey].Increment(1, now);
    }
}

void TPartitionActor::UpdateNetworkStat(
    const TInstant& now,
    ui64 value)
{
    GetResourceMetrics()->Network.Increment(value, now);
}

void TPartitionActor::UpdateStorageStat(i64 value)
{
    GetResourceMetrics()->StorageUser.Increment(value);
}

void TPartitionActor::UpdateCPUUsageStat(TInstant now, ui64 execCylces)
{
    const auto duration = CyclesToDurationSafe(execCylces);
    UserCPUConsumption += duration.MicroSeconds();
    GetResourceMetrics()->CPU.Increment(duration.MicroSeconds(), now);
}

void TPartitionActor::UpdateResourceMetrics(
    TUpdateWriteThroughput& writeThroughput)
{
    UpdateWriteThroughput(
        writeThroughput.Now,
        writeThroughput.Channel,
        writeThroughput.Group,
        writeThroughput.Value);
}

void TPartitionActor::UpdateResourceMetrics(
    TUpdateReadThroughput& readThroughput)
{
    UpdateReadThroughput(
        readThroughput.Now,
        readThroughput.Channel,
        readThroughput.Group,
        readThroughput.Value,
        readThroughput.IsOverlayDisk);
}

void TPartitionActor::UpdateResourceMetrics(TUpdateNetworkStat& networkStat)
{
    UpdateNetworkStat(
        networkStat.Now,
        networkStat.Value);
}

void TPartitionActor::UpdateResourceMetrics(TUpdateStorageStat& storageStat)
{
    UpdateStorageStat(storageStat.Value);
}

void TPartitionActor::UpdateResourceMetrics(TUpdateCPUUsageStat& cpuUsageStat)
{
    UpdateCPUUsageStat(cpuUsageStat.Now, cpuUsageStat.Value);
}

bool TPartitionActor::InitReadWriteBlockRange(
    ui64 blockIndex,
    ui32 blockCount,
    TBlockRange64* range) const
{
    if (!blockCount) {
        return false;
    }

    *range = TBlockRange64::WithLength(blockIndex, blockCount);

    return
        State->CheckBlockRange(*range) &&
        (range->Size() <= Config->GetMaxReadWriteRangeSize() / State->GetBlockSize());
}

bool TPartitionActor::InitChangedBlocksRange(
    ui64 blockIndex,
    ui32 blockCount,
    TBlockRange64* range) const
{
    if (!blockCount) {
        return false;
    }

    *range = TBlockRange64::WithLength(blockIndex, blockCount);

    return
        State->CheckBlockRange(*range) &&
        (range->Size() <= Config->GetMaxChangedBlocksRangeBlocksCount());
}

bool TPartitionActor::UpdateChannelPermissions(
    const TActorContext& ctx,
    ui32 channel,
    EChannelPermissions permissions)
{
    bool res = State->UpdatePermissions(channel, permissions);
    if (res) {
        SendBackpressureReport(ctx);
    }
    return res;
}

void TPartitionActor::SendBackpressureReport(const TActorContext& ctx) const
{
    NCloud::Send(
        ctx,
        LauncherID(),
        std::make_unique<TEvPartition::TEvBackpressureReport>(
            MakeIntrusive<TCallContext>(),
            State->CalculateCurrentBackpressure()
        ));
}

void TPartitionActor::HandleSetTidyUpPartitionMode(
    const TEvPartition::TEvSetTidyUpPartitionMode::TPtr& ev,
    const TActorContext& ctx)
{
    const bool enabled = ev->Get()->Enabled &&
        Config->GetMaxBlobsPerRangeInTidyUpMode();
    if (TidyUpPartitionMode == enabled) {
        return;
    }

    TidyUpPartitionMode = enabled;
    TidyUpCompleted = false;
    ProcessTidyUp(ctx);
}

void TPartitionActor::ProcessTidyUp(const TActorContext& ctx)
{
    if (!TidyUpPartitionMode || TidyUpCompleted || CurrentState != STATE_WORK) {
        return;
    }

    EnqueueFlushIfNeeded(ctx);
    EnqueueTrimFreshLogIfNeeded(ctx);
    EnqueueCompactionIfNeeded(ctx);
    EnqueueCleanupIfNeeded(ctx);
    EnqueueCollectGarbageIfNeeded(ctx);

    const ui64 collectCommitId = State->GetCollectCommitId();
    const auto& garbageQueue = State->GetGarbageQueue();
    const size_t pendingGcBlobs =
        garbageQueue.GetNewBlobsCount(collectCommitId) +
        garbageQueue.GetGarbageBlobsCount(collectCommitId);

    // No new writes arrive in tidy-up mode.
    // Wait for startup recovery and scheduled operations to finish.
    // Also check for pending work.
    if (CompactionMapLoadState ||
        State->GetFlushState().GetOperationState().Status !=
            EOperationStatus::Idle ||
        State->GetTrimFreshLogState().Status != EOperationStatus::Idle ||
        State->GetCompactionState(ECompactionType::Tablet).Status !=
            EOperationStatus::Idle ||
        State->GetCleanupState().Status != EOperationStatus::Idle ||
        State->GetCollectGarbageState().Status != EOperationStatus::Idle ||
        State->CollectGarbageHardRequested ||
        !State->GetStartupGcExecuted() ||
        pendingGcBlobs >= GetCollectGarbageThreshold() ||
        HasPendingCompaction(ctx) ||
        State->HasBlobCountToCleanupReachedThreshold(
            State->GetCleanupCommitId(), GetCleanupThreshold()) ||
        State->GetAddConfirmedBlobsState().Status != EOperationStatus::Idle)
    {
        return;
    }

    TidyUpCompleted = true;
    SendGarbageCollectorCompleted(ctx, true);
}

void TPartitionActor::SendGarbageCollectorCompleted(
    const TActorContext& ctx,
    bool tidyUpCompleted) const
{
    LOG_INFO(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Send garbage collector completed",
        LogTitle.GetWithTime().c_str());
    NCloud::Send(
        ctx,
        LauncherID(),
        std::make_unique<TEvPartition::TEvGarbageCollectorCompleted>(
            TabletID(), tidyUpCompleted));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    PendingPoisonPills.push_back(CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        MakeIntrusive<TCallContext>()));

    if (CurrentState != STATE_ZOMBIE) {
        LOG_INFO(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Stop tablet because of PoisonPill request",
            LogTitle.GetWithTime().c_str());

        Suicide(ctx);
    }
}

void TPartitionActor::HandleUpdateCounters(
    const TEvPartitionPrivate::TEvUpdateCounters::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    UpdateCountersScheduled = false;

    UpdateCounters(ctx);
    ScheduleCountersUpdate(ctx);
    ProcessTidyUp(ctx);

    if (CurrentState == STATE_WORK && GetFreshBlobAgeFlushThreshold()) {
        EnqueueFlushIfNeeded(ctx);
    }
}

void TPartitionActor::HandleUpdateYellowState(
    const TEvPartitionPrivate::TEvUpdateYellowState::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    UpdateYellowStateScheduled = false;

    UpdateYellowState(ctx);
}

void TPartitionActor::HandleSendBackpressureReport(
    const TEvPartitionPrivate::TEvSendBackpressureReport::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    if (State) {
        SendBackpressureReport(ctx);
    }

    ctx.Schedule(
        BackpressureReportSendInterval,
        new TEvPartitionPrivate::TEvSendBackpressureReport());
}

void TPartitionActor::RebootPartitionOnCommitIdOverflow(
    const TActorContext& ctx,
    const TStringBuf& requestName)
{
    LOG_ERROR(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s CommitId overflow in %s. Restarting partition",
        LogTitle.GetWithTime().c_str(),
        ToString(requestName).c_str());
    ReportTabletCommitIdOverflow({{"disk", PartitionConfig.GetDiskId()}});
    Suicide(ctx);
}

void TPartitionActor::RebootPartitionOnCollectCounterOverflow(
    const TActorContext& ctx,
    const TStringBuf& requestName)
{
    LOG_ERROR(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s CollectCounter overflow in %s. Restarting partition",
        LogTitle.GetWithTime().c_str(),
        ToString(requestName).c_str());
    ReportTabletCollectCounterOverflow({{"disk", PartitionConfig.GetDiskId()}});
    Suicide(ctx);
}

void TPartitionActor::HandleCheckBlobstorageStatusResult(
    const TEvTablet::TEvCheckBlobstorageStatusResult::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    bool anyFreshChannelPermissionsUpdated = false;
    bool anyChannelYellow = false;
    for (const auto& channel: Info()->Channels) {
        bool diskSpaceYellowMove = false;
        bool diskSpaceYellowStop = false;
        bool diskSpaceLightOrange = false;
        if (auto latestEntry = channel.LatestEntry()) {
            diskSpaceYellowMove = IsIn(msg->LightYellowMoveGroups, latestEntry->GroupID);
            diskSpaceYellowStop = IsIn(msg->YellowStopGroups, latestEntry->GroupID);
            diskSpaceLightOrange = IsIn(msg->LightOrangeGroups, latestEntry->GroupID);
        }

        EChannelPermissions permissions = {};
        if (!diskSpaceLightOrange) {
            permissions |= EChannelPermission::SystemWritesAllowed;
        }
        if (!diskSpaceYellowStop) {
            permissions |= EChannelPermission::UserWritesAllowed;
        }
        bool updated =
            UpdateChannelPermissions(ctx, channel.Channel, permissions);
        anyFreshChannelPermissionsUpdated |=
            updated && State->GetChannelDataKind(channel.Channel) ==
                           EChannelDataKind::Fresh;

        anyChannelYellow |= diskSpaceYellowMove;
    }

    if (anyChannelYellow) {
        ScheduleYellowStateUpdate(ctx);
        ReassignChannelsIfNeeded(ctx);
    }

    if (FreshBlocksWriter && anyFreshChannelPermissionsUpdated) {
        ForwardMessageToActor(ev, ctx, FreshBlocksWriter);
    }
}

void TPartitionActor::MapBaseDiskIdToTabletId(const NActors::TActorContext& ctx)
{
    if (State && State->GetBaseDiskTabletId() != 0) {
        auto request = std::make_unique<TEvVolume::TEvMapBaseDiskIdToTabletId>(
            State->GetBaseDiskId(),
            State->GetBaseDiskTabletId());

        auto event = std::make_unique<IEventHandle>(
            MakeVolumeProxyServiceId(),
            SelfId(),
            request.release());

        LOG_INFO(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Sending MapBaseDiskIdToTabletId to VolumeProxy: BaseDiskId=%s "
            "BaseTabletId=%lu",
            LogTitle.GetWithTime().c_str(),
            State->GetBaseDiskId().Quote().c_str(),
            State->GetBaseDiskTabletId());

        ctx.Send(event.release());

        StartBaseDiskKeepAliveActorIfNeeded(ctx);
    }
}

void TPartitionActor::ClearBaseDiskIdToTabletIdMapping(
    const NActors::TActorContext& ctx)
{
    if (BaseDiskKeepAliveActorId) {
        NCloud::Send<TEvents::TEvPoisonPill>(ctx, BaseDiskKeepAliveActorId);
        BaseDiskKeepAliveActorId = {};
    }

    if (State && State->GetBaseDiskTabletId() != 0) {
        auto request = std::make_unique<
            TEvVolume::TEvClearBaseDiskIdToTabletIdMapping>(
                State->GetBaseDiskId());

        auto event = std::make_unique<IEventHandle>(
            MakeVolumeProxyServiceId(),
            SelfId(),
            request.release());

        LOG_INFO(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Sending ClearBaseDiskIdToTabletIdMapping to VolumeProxy: "
            "BaseDiskId=%s",
            LogTitle.GetWithTime().c_str(),
            State->GetBaseDiskId().Quote().c_str());
        ctx.Send(event.release());
    }
}

void TPartitionActor::StartBaseDiskKeepAliveActorIfNeeded(
    const TActorContext& ctx)
{
    // Ping the base disk twice per inactivity timeout, so the pipe is
    // always refreshed before VolumeProxy would close it as idle.
    const auto keepAliveInterval =
        Config->GetVolumeProxyPipeInactivityTimeout() / 2;
    if (Config->GetBaseDiskPipeKeepAliveEnabled() &&
        !BaseDiskKeepAliveActorId && keepAliveInterval)
    {
        BaseDiskKeepAliveActorId = NCloud::Register<TBaseDiskKeepAliveActor>(
            ctx,
            State->GetBaseDiskId(),
            keepAliveInterval,
            LogTitle.GetChildWithTags(
                GetCycleCount(),
                {{"BaseDiskId", State->GetBaseDiskId()}}));
    }
}

void TPartitionActor::HandleReassignTabletResponse(
    const TEvHiveProxy::TEvReassignTabletResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (FAILED(msg->GetStatus())) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Reassign request failed",
            LogTitle.GetWithTime().c_str());
        ReassignRequestSentTs = TInstant::Zero();
    }
}

void TPartitionActor::HandleDrain(
    const TEvPartition::TEvDrainRequest::TPtr& ev,
    const TActorContext& ctx)
{
    SharedState->AccessDrainActorCompanion()->HandleDrain(ev, ctx);
}

void TPartitionActor::HandleWaitForInFlightWrites(
    const TEvPartition::TEvWaitForInFlightWritesRequest::TPtr& ev,
    const TActorContext& ctx)
{
    SharedState->AccessDrainActorCompanion()->HandleWaitForInFlightWrites(
        ev,
        ctx);
}

void TPartitionActor::HandleLockAndDrainRange(
    const TEvPartition::TEvLockAndDrainRangeRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_UNUSED(ev);
    Y_UNUSED(ctx);
    Y_DEBUG_ABORT_UNLESS(0);
}

void TPartitionActor::HandleWakeupOnBoot(
    const TEvents::TEvWakeup::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto& msg = ev->Get();

    if (msg->Tag != BootWakeupEventTag) {
        return;
    }

    LOG_ERROR(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s Tablet booting takes too long, sending poison pill",
        LogTitle.GetWithTime().c_str());

    Suicide(ctx);
}

void TPartitionActor::HandleWriteBlob(
    const TEvPartitionCommonPrivate::TEvWriteBlobRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    IOCompanion->HandleWriteBlob(ev, ctx);
}

void TPartitionActor::HandleReadBlob(
    const TEvPartitionCommonPrivate::TEvReadBlobRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    IOCompanion->HandleReadBlob(ev, ctx);
}

void TPartitionActor::HandlePatchBlob(
    const TEvPartitionCommonPrivate::TEvPatchBlobRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    IOCompanion->HandlePatchBlob(ev, ctx);
}

bool TPartitionActor::HandleRequests(STFUNC_SIG)
{
    switch (ev->GetTypeRewrite()) {
        BLOCKSTORE_PARTITION_REQUESTS(BLOCKSTORE_HANDLE_REQUEST, TEvPartition)
        BLOCKSTORE_PARTITION_REQUESTS_PRIVATE(
            BLOCKSTORE_HANDLE_REQUEST,
            TEvPartitionPrivate)
        BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE(
            BLOCKSTORE_HANDLE_REQUEST,
            TEvPartitionCommonPrivate)
        BLOCKSTORE_PARTITION_REQUESTS_FWD_SERVICE(
            BLOCKSTORE_HANDLE_REQUEST,
            TEvService)
        BLOCKSTORE_PARTITION_REQUESTS_FWD_VOLUME(
            BLOCKSTORE_HANDLE_REQUEST,
            TEvVolume)

        default:
            return false;
    }

    return true;
}

bool TPartitionActor::RejectRequests(STFUNC_SIG)
{
    switch (ev->GetTypeRewrite()) {
        BLOCKSTORE_PARTITION_REQUESTS(BLOCKSTORE_REJECT_REQUEST, TEvPartition)
        BLOCKSTORE_PARTITION_REQUESTS_PRIVATE(
            BLOCKSTORE_REJECT_REQUEST,
            TEvPartitionPrivate)
        BLOCKSTORE_PARTITION_COMMON_REQUESTS_PRIVATE(
            BLOCKSTORE_REJECT_REQUEST,
            TEvPartitionCommonPrivate)
        BLOCKSTORE_PARTITION_REQUESTS_FWD_SERVICE(
            BLOCKSTORE_REJECT_REQUEST,
            TEvService)
        BLOCKSTORE_PARTITION_REQUESTS_FWD_VOLUME(
            BLOCKSTORE_REJECT_REQUEST,
            TEvVolume)

        default:
            return false;
    }

    return true;
}

void TPartitionActor::SetFirstGarbageCollectionCompleted()
{
    FirstGarbageCollectionCompleted = true;
}

bool TPartitionActor::IsFirstGarbageCollectionCompleted() const
{
    return FirstGarbageCollectionCompleted;
}

TDuration TPartitionActor::GetBlobStorageAsyncRequestTimeout() const
{
    return PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
               ? Config->GetBlobStorageAsyncRequestTimeoutSSD()
               : Config->GetBlobStorageAsyncRequestTimeoutHDD();
}

TDuration TPartitionActor::GetFreshBlobAgeFlushThreshold() const
{
    return PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
               ? Config->GetFreshBlobAgeFlushThresholdSSD()
               : Config->GetFreshBlobAgeFlushThresholdHDD();
}

ui32 TPartitionActor::GetFreshDeadBlobByteCountTrimThreshold() const
{
    return PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
               ? Config->GetFreshDeadBlobByteCountTrimThresholdSSD()
               : Config->GetFreshDeadBlobByteCountTrimThresholdHDD();
}

bool TPartitionActor::IsSelectiveTrimEnabled() const
{
    const bool enabled =
        PartitionConfig.GetStorageMediaKind() == NProto::STORAGE_MEDIA_SSD
            ? Config->GetFreshSelectiveTrimEnabledSSD()
            : Config->GetFreshSelectiveTrimEnabledHDD();
    return enabled && GetFreshDeadBlobByteCountTrimThreshold();
}

void TPartitionActor::CreateFreshBlocksCompanionClient()
{
    FreshBlocksCompanionClient =
        std::make_unique<TFreshBlocksCompanionClient>(*this);
}

void TPartitionActor::CreateIOCompanionClient()
{
    IOCompanionClient = std::make_unique<TIOCompanionClient>(*this);
}

bool TPartitionActor::IsFreshBlocksWriterEnabled() const
{
    return FreshBlocksWriterEnabled;
}

bool TPartitionActor::IsReadBlockMaskOnCompactionOptimizationEnabled() const
{
    return Config->GetReadBlockMaskOnCompactionOptimizationEnabled() ||
           Config->IsReadBlockMaskOnCompactionOptimizationFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsVerifyRecreatedBlobMetasOnCleanupEnabled() const
{
    return Config->GetVerifyRecreatedBlobMetasOnCleanup() ||
           Config->IsVerifyRecreatedBlobMetasOnCleanupFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsUseRecreatedBlobMetasOnCleanupEnabled() const
{
    return Config->GetUseRecreatedBlobMetasOnCleanup() ||
           Config->IsUseRecreatedBlobMetasOnCleanupFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsDynamicGarbageCompactionThrottlingEnabled() const
{
    return Config->GetEnableDynamicGarbageCompactionThrottling() ||
           Config->IsDynamicGarbageCompactionThrottlingFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsMixedBlocksFilterEnabled() const
{
    return Config->GetMixedBlocksFilterEnabled() ||
           Config->IsMixedBlocksFilterFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsCheckpointAwareCleanupEnabled() const
{
    return Config->GetCheckpointAwareCleanupEnabled() ||
           Config->IsCheckpointAwareCleanupFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

bool TPartitionActor::IsMergedBlobsCompressionEnabled() const
{
    return Config->GetMergedBlobsCompressionEnabled() ||
           Config->IsMergedBlobsCompressionFeatureEnabled(
               PartitionConfig.GetCloudId(),
               PartitionConfig.GetFolderId(),
               PartitionConfig.GetDiskId());
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TPartitionActor::StateBoot)
{
    UpdateActorStatsSampled(ActorContext());

    if (ev->GetTypeRewrite() == TEvTablet::EvBoot &&
        Config->GetPartitionBootTimeout())
    {
        ActorContext().Schedule(
            Config->GetPartitionBootTimeout(),
            new TEvents::TEvWakeup(BootWakeupEventTag));
    }

    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvPartition::TEvSetTidyUpPartitionMode, HandleSetTidyUpPartitionMode);

        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);

        HFunc(TEvPartitionPrivate::TEvUpdateCounters, HandleUpdateCounters);
        HFunc(TEvPartitionPrivate::TEvSendBackpressureReport, HandleSendBackpressureReport);

        HFunc(
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest,
            HandleGetPartCountersRequest);

        BLOCKSTORE_HANDLE_REQUEST(WaitReady, TEvPartition)

        HFunc(TEvents::TEvWakeup, HandleWakeupOnBoot);

        IgnoreFunc(TEvHiveProxy::TEvReassignTabletResponse);

        default:
            if (!RejectRequests(ev)) {
                StateInitImpl(ev, SelfId());
            }
            break;
    }
}

STFUNC(TPartitionActor::StateInit)
{
    UpdateActorStatsSampled(ActorContext());
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvPartition::TEvSetTidyUpPartitionMode, HandleSetTidyUpPartitionMode);

        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);

        HFunc(TEvPartitionPrivate::TEvUpdateCounters, HandleUpdateCounters);
        HFunc(TEvPartitionPrivate::TEvSendBackpressureReport, HandleSendBackpressureReport);
        HFunc(
            TEvPartitionCommonPrivate::TEvLoadFreshBlobsCompleted,
            FreshBlocksCompanion->HandleLoadFreshBlobsCompleted);
        HFunc(
            TEvPartitionPrivate::TEvConfirmBlobsCompleted,
            HandleConfirmBlobsCompleted);
        HFunc(TEvPartitionPrivate::TEvLoadCompactionMapChunkRequest, HandleLoadCompactionMapChunk);
        HFunc(TEvPartitionPrivate::TEvLoadMixedBlocksFilterChunkRequest, HandleLoadMixedBlocksFilterChunk);

        HFunc(TEvVolume::TEvGetUsedBlocksResponse, HandleGetUsedBlocksResponse);

        HFunc(
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest,
            HandleGetPartCountersRequest);

        BLOCKSTORE_HANDLE_REQUEST(WaitReady, TEvPartition)

        // Wakeup function should handle wakeup event taking into account that
        // there is wakeup event scheduled during boot stage with
        // TPartitionActor::BootWakeupEventTag tag.
        IgnoreFunc(TEvents::TEvWakeup)

        IgnoreFunc(TEvHiveProxy::TEvReassignTabletResponse);

        default:
            if (!RejectRequests(ev) &&
                !HandleDefaultEvents(ev, SelfId()))
            {
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::PARTITION,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

STFUNC(TPartitionActor::StateWork)
{
    UpdateActorStatsSampled(ActorContext());
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(TEvPartition::TEvSetTidyUpPartitionMode, HandleSetTidyUpPartitionMode);

        HFunc(TEvTablet::TEvCheckBlobstorageStatusResult, HandleCheckBlobstorageStatusResult);

        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);

        HFunc(TEvPartitionPrivate::TEvUpdateCounters, HandleUpdateCounters);
        HFunc(TEvPartitionPrivate::TEvUpdateResourceMetrics, HandleUpdateResourceMetrics);
        HFunc(TEvPartitionPrivate::TEvUpdateYellowState, HandleUpdateYellowState);
        HFunc(TEvPartitionPrivate::TEvSendBackpressureReport, HandleSendBackpressureReport);
        HFunc(TEvPartitionPrivate::TEvProcessWriteQueue, HandleProcessWriteQueue);

        HFunc(
            TEvPartitionCommonPrivate::TEvReadBlobCompleted,
            IOCompanion->HandleReadBlobCompleted);
        HFunc(
            TEvPartitionCommonPrivate::TEvLongRunningOperation,
            IOCompanion->HandleLongRunningBlobOperation);
        HFunc(
            TEvPartitionCommonPrivate::TEvWriteBlobCompleted,
            IOCompanion->HandleWriteBlobCompleted);
        HFunc(
            TEvPartitionCommonPrivate::TEvPatchBlobCompleted,
            IOCompanion->HandlePatchBlobCompleted);
        HFunc(TEvPartitionPrivate::TEvReadBlocksCompleted, HandleReadBlocksCompleted);
        HFunc(
            TEvPartitionCommonPrivate::TEvWriteFreshBlocksCompleted,
            HandleWriteFreshBlocksCompleted);
        HFunc(
            TEvPartitionPrivate::TEvWriteBlocksCompleted,
            HandleWriteBlocksCompleted);
        HFunc(TEvPartitionPrivate::TEvZeroBlocksCompleted, HandleZeroBlocksCompleted);
        HFunc(
            TEvPartitionCommonPrivate::TEvZeroFreshBlocksCompleted,
            HandleZeroFreshBlocksCompleted);
        HFunc(TEvPartitionPrivate::TEvFlushCompleted, HandleFlushCompleted);
        HFunc(TEvPartitionCommonPrivate::TEvTrimFreshLogCompleted, HandleTrimFreshLogCompleted);
        HFunc(TEvPartitionPrivate::TEvCompactionCompleted, HandleCompactionCompleted);
        HFunc(TEvPartitionPrivate::TEvMetadataRebuildCompleted, HandleMetadataRebuildCompleted);
        HFunc(TEvPartitionPrivate::TEvScanDiskCompleted, HandleScanDiskCompleted);
        HFunc(TEvPartitionPrivate::TEvCollectGarbageCompleted, HandleCollectGarbageCompleted);
        HFunc(TEvPartitionPrivate::TEvForcedCompactionCompleted, HandleForcedCompactionCompleted);
        HFunc(TEvPartitionPrivate::TEvGetChangedBlocksCompleted, HandleGetChangedBlocksCompleted);
        HFunc(TEvPartitionPrivate::TEvAddConfirmedBlobsCompleted, HandleAddConfirmedBlobsCompleted);
        HFunc(TEvPartitionCommonPrivate::TEvDescribeBlocksCompleted, HandleDescribeBlocksCompleted);
        HFunc(TEvPartitionPrivate::TEvLoadCompactionMapChunkRequest, HandleLoadCompactionMapChunk);
        HFunc(TEvPartitionPrivate::TEvLoadMixedBlocksFilterChunkRequest, HandleLoadMixedBlocksFilterChunk);
        HFunc(
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest,
            HandleGetPartCountersRequest);

        HFunc(TEvHiveProxy::TEvReassignTabletResponse, HandleReassignTabletResponse);

        HFunc(
            TEvPartitionCommonPrivate::TEvExecuteTransactions,
            HandleExecuteTransactions);

        HFunc(
            TEvPartitionCommonPrivate::TEvProcessStorageStatusFlags,
            HandleProcessStorageStatusFlags);

        HFunc(
            TEvPartitionCommonPrivate::TEvReassignChannelsIfNeeded,
            HandleReassignChannelsIfNeeded);

        HFunc(TEvPartitionPrivate::TEvResumeFlush, HandleResumeFlush);

        IgnoreFunc(TEvPartitionPrivate::TEvCleanupResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCollectGarbageResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCompactionResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCompactionReadBlobInfoResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvMetadataRebuildUsedBlocksResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvMetadataRebuildBlockCountResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvFlushResponse);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvTrimFreshLogResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvAddConfirmedBlobsResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvDeleteUnconfirmedBlobsResponse);

        // Wakeup function should handle wakeup event taking into account that
        // there is wakeup event scheduled during boot stage with
        // TPartitionActor::BootWakeupEventTag tag.
        IgnoreFunc(TEvents::TEvWakeup)

        default:
            if (!HandleRequests(ev) &&
                !HandleDefaultEvents(ev, SelfId()))
            {
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::PARTITION,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

STFUNC(TPartitionActor::StateZombie)
{
    UpdateActorStatsSampled(ActorContext());
    switch (ev->GetTypeRewrite()) {
        IgnoreFunc(TEvPartition::TEvSetTidyUpPartitionMode);

        HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
        IgnoreFunc(TEvTablet::TEvTabletStop);

        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        IgnoreFunc(TEvTabletPipe::TEvServerConnected);
        IgnoreFunc(TEvTabletPipe::TEvServerDisconnected);

        IgnoreFunc(TEvPartitionPrivate::TEvUpdateCounters);
        IgnoreFunc(TEvPartitionPrivate::TEvUpdateResourceMetrics);
        IgnoreFunc(TEvPartitionPrivate::TEvUpdateYellowState);
        IgnoreFunc(TEvPartitionPrivate::TEvSendBackpressureReport);
        IgnoreFunc(TEvPartitionPrivate::TEvProcessWriteQueue);
        HFunc(
            TEvPartitionCommonPrivate::TEvGetPartCountersRequest,
            RejectGetPartCountersRequest);

        IgnoreFunc(TEvPartitionCommonPrivate::TEvReadBlobCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvLongRunningOperation);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvTrimFreshLogCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvWriteBlobCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvPatchBlobCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvReadBlocksCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvWriteBlocksCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvWriteFreshBlocksCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvZeroBlocksCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvZeroFreshBlocksCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvFlushCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvCompactionCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvMetadataRebuildCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvScanDiskCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvCollectGarbageCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvForcedCompactionCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvGetChangedBlocksCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvAddConfirmedBlobsCompleted);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvDescribeBlocksCompleted);
        IgnoreFunc(TEvPartitionPrivate::TEvLoadCompactionMapChunkRequest);
        IgnoreFunc(TEvPartitionPrivate::TEvLoadMixedBlocksFilterChunkRequest);

        IgnoreFunc(TEvPartitionPrivate::TEvCleanupResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCollectGarbageResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCompactionResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvCompactionReadBlobInfoResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvMetadataRebuildUsedBlocksResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvMetadataRebuildBlockCountResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvFlushResponse);
        IgnoreFunc(TEvPartitionCommonPrivate::TEvTrimFreshLogResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvAddConfirmedBlobsResponse);
        IgnoreFunc(TEvPartitionPrivate::TEvDeleteUnconfirmedBlobsResponse);

        IgnoreFunc(TEvPartitionCommonPrivate::TEvProcessStorageStatusFlags);

        IgnoreFunc(TEvPartitionCommonPrivate::TEvReassignChannelsIfNeeded);

        IgnoreFunc(TEvHiveProxy::TEvReassignTabletResponse);

        IgnoreFunc(TEvPartitionCommonPrivate::TEvExecuteTransactions);

        IgnoreFunc(TEvPartitionPrivate::TEvResumeFlush);

        // Wakeup function should handle wakeup event taking into account that
        // there is wakeup event scheduled during boot stage with
        // TPartitionActor::BootWakeupEventTag tag.
        IgnoreFunc(TEvents::TEvWakeup)

        default:
            if (!RejectRequests(ev)) {
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::PARTITION,
                    __PRETTY_FUNCTION__);
            }
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleGetPartitionInfo(
    const TEvVolume::TEvGetPartitionInfoRequest::TPtr& ev,
    const TActorContext& ctx)
{
    LOG_DEBUG(
        ctx,
        TBlockStoreComponents::PARTITION,
        "%s GetPartitionInfo request",
        LogTitle.GetWithTime().c_str());

    State->UpdateWithThreadSafeStats(SharedState->PartStats);
    auto json = State->AsJson();
    auto response = std::make_unique<TEvVolume::TEvGetPartitionInfoResponse>();
    response->Record.SetPayload(json.GetStringRobust());
    NCloud::Send(ctx, ev->Sender, std::move(response), ev->Cookie);
}

////////////////////////////////////////////////////////////////////////////////

void SetCounters(
    NProto::TIOCounters& counters,
    const TDuration execTime,
    const TDuration waitTime,
    ui64 blocksCount)
{
    counters.SetRequestsCount(1);
    counters.SetExecTime(execTime.MicroSeconds());
    counters.SetWaitTime(waitTime.MicroSeconds());
    counters.SetBlocksCount(blocksCount);
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError VerifyBlockChecksum(
    const ui32 actualChecksum,
    const NKikimr::TLogoBlobID& blobID,
    const ui64 blockIndex,
    const ui16 blobOffset,
    const ui32 expectedChecksum,
    const TString& diskId,
    const TString& cloudId,
    const TString& folderId)
{
    if (expectedChecksum == 0) {
        // 0 is a special case - block digest calculation can be
        // switched on and off => some blobs may not have digests for
        // some blocks
        //
        // we should just skip validation for this block

        return {};
    }

    if (actualChecksum != expectedChecksum) {
        ReportBlockDigestMismatchInBlob(
            diskId,
            cloudId,
            folderId,
            {{"BlockIndex", blockIndex},
             {"blobOffset", blobOffset},
             {"blob", blobID.ToString()}});
        // we might read proper data upon retry - let's give it a chance
        return MakeError(
            E_REJECTED,
            TStringBuilder() << "block digest mismatch, block="
                << blockIndex << ", offset=" << blobOffset
                << ", blobId=" << blobID
                << ", expected=" << expectedChecksum
                << ", actual=" << actualChecksum);
    }

    return {};
}

NProto::TError VerifyBlockChecksum(
    const ui32 actualChecksum,
    const NKikimr::TLogoBlobID& blobID,
    const ui64 blockIndex,
    const ui16 blobOffset,
    const ui32 expectedChecksum,
    const TVolumeLabelsConstPtr& volumeLabels)
{
    return VerifyBlockChecksum(
        actualChecksum,
        blobID,
        blockIndex,
        blobOffset,
        expectedChecksum,
        volumeLabels->DiskId,
        volumeLabels->CloudId,
        volumeLabels->FolderId);
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleUpdateResourceMetrics(
    const TEvPartitionPrivate::TEvUpdateResourceMetrics::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    auto updates = SharedState->ResourceMetricsQueue.PopAll();
    for (auto& update: updates) {
        std::visit([&](auto&& arg) { UpdateResourceMetrics(arg); }, update);
    }

    // Schedule the next update
    ctx.Schedule(
        Config->GetResourceMetricsUpdateInterval(),
        std::make_unique<TEvPartitionPrivate::TEvUpdateResourceMetrics>()
            .release());

    // Update partition stats from FreshBlocksWriter in case that some stats are
    // stuck.
    State->UpdateWithThreadSafeStats(SharedState->PartStats);
}

void TPartitionActor::HandleGetCompactionCounters(
    const TEvPartitionPrivate::TEvGetCompactionCountersRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto response = std::make_unique<
        TEvPartitionPrivate::TEvGetCompactionCountersResponse>(
        State->GetCompactionMap().Get(msg->BlockIndex));

    NCloud::Reply(ctx, *ev, std::move(response));
}

void TPartitionActor::HandleGetFreshChannelsInfo(
    const TEvPartitionCommonPrivate::TEvGetFreshChannelsInfoRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto response = std::make_unique<
        TEvPartitionCommonPrivate::TEvGetFreshChannelsInfoResponse>();

    response->TabletInfo = MakeIntrusive<NKikimr::TTabletStorageInfo>(*Info());
    response->ChannelsCount = State->GetChannelCount();
    response->Generation = Executor()->Generation();

    response->SharedState = SharedState;

    for (size_t i = 0; i < State->GetChannelCount(); ++i) {
        response->ChannelPermissions.emplace_back(
            State->GetChannelPermissions(i));
    }

    FreshBlocksWriter = ev->Sender;

    NCloud::Reply(ctx, *ev, std::move(response));
}

void TPartitionActor::HandleExecuteTransactions(
    const TEvPartitionCommonPrivate::TEvExecuteTransactions::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto& msg = *ev->Get();
    for (auto& tx: msg.Transactions) {
        ExecuteTx(ctx, std::move(tx));
    }
}

void TPartitionActor::ProcessStorageStatusFlags(
    const NActors::TActorContext& ctx,
    NKikimr::TStorageStatusFlags flags,
    ui32 channel,
    ui32 generation,
    double approximateFreeSpaceShare,
    bool notifyFreshBlocksWriter)
{
    const ui32 groupId = Info()->GroupFor(channel, generation);

    if (!IsValid(flags)) {
        return;
    }

    const auto permissions = StorageStatusFlags2ChannelPermissions(flags);
    bool channelPermissionsUpdated =
        UpdateChannelPermissions(ctx, channel, permissions);
    State->UpdateChannelFreeSpaceShare(channel, approximateFreeSpaceShare);

    const bool isYellowStop = HasYellowStop(flags);
    const bool isYellowMove = HasYellowMove(flags);

    if (isYellowStop) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Yellow stop flag received for channel %u and group %u",
            LogTitle.GetWithTime().c_str(),
            channel,
            groupId);

        ScheduleYellowStateUpdate(ctx);
        ReassignChannelsIfNeeded(ctx);
    } else if (isYellowMove) {
        LOG_WARN(
            ctx,
            TBlockStoreComponents::PARTITION,
            "%s Yellow move flag received for channel %u and group %u",
            LogTitle.GetWithTime().c_str(),
            channel,
            groupId);

        State->RegisterReassignRequestFromBlobStorage(channel);
        ReassignChannelsIfNeeded(ctx);
    }

    if (notifyFreshBlocksWriter && FreshBlocksWriter &&
        State->GetChannelDataKind(channel) == EChannelDataKind::Fresh &&
        (isYellowMove || isYellowStop || channelPermissionsUpdated))
    {
        auto request = std::make_unique<
            TEvPartitionCommonPrivate::TEvProcessStorageStatusFlags>(
            flags,
            channel,
            generation,
            approximateFreeSpaceShare);
        NCloud::Send(ctx, FreshBlocksWriter, std::move(request));
    }
}

void TPartitionActor::HandleProcessStorageStatusFlags(
    const TEvPartitionCommonPrivate::TEvProcessStorageStatusFlags::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    ProcessStorageStatusFlags(
        ctx,
        ev->Get()->Flags,
        ev->Get()->Channel,
        ev->Get()->Generation,
        ev->Get()->ApproximateFreeSpaceShare,
        false);   // without notifying FreshBlocksWriter
}

void TPartitionActor::HandleReassignChannelsIfNeeded(
    const TEvPartitionCommonPrivate::TEvReassignChannelsIfNeeded::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_UNUSED(ev);
    ReassignChannelsIfNeeded(ctx);
}

}   // namespace NCloud::NBlockStore::NStorage::NPartition
