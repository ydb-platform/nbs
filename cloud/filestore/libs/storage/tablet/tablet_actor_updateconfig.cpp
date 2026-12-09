#include "tablet_actor.h"

#include "helpers.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <util/string/join.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

TString ValidateUpdateConfigRequest(
    const NProto::TFileSystem& oldConfig,
    const NProto::TFileSystem& newConfig)
{
    const ui32 oldBlockSize = oldConfig.GetBlockSize();
    const ui32 newBlockSize = newConfig.GetBlockSize();

    if (oldBlockSize != newBlockSize) {
        return TStringBuilder()
            << "it's not allowed to change blockSize"
            << " (old: " << oldBlockSize
            << ", new: " << newBlockSize
            << ")";
    }

    const ui32 oldChannelCount = oldConfig.ExplicitChannelProfilesSize();
    const ui32 newChannelCount = newConfig.ExplicitChannelProfilesSize();

    if (oldChannelCount > newChannelCount) {
        return TStringBuilder()
            << "it's not allowed to decrease channelCount"
            << " (old: " << oldChannelCount
            << ", new: " << newChannelCount
            << ")";
    }

    using TChannelDiff = std::tuple<ui32, EChannelDataKind, EChannelDataKind>;
    TVector<TChannelDiff> changedChannels;

    for (ui32 c = 0; c < oldChannelCount; ++c) {
        const auto oldDataKind = static_cast<EChannelDataKind>(oldConfig
            .GetExplicitChannelProfiles(c)
            .GetDataKind());

        const auto newDataKind = static_cast<EChannelDataKind>(newConfig
            .GetExplicitChannelProfiles(c)
            .GetDataKind());

        if (oldDataKind != newDataKind) {
            changedChannels.emplace_back(c, oldDataKind, newDataKind);
        }
    }

    if (changedChannels) {
        auto error = TStringBuilder()
            << "it's not allowed to change dataKind of existing channels [";

        for (const auto& [c, oldDataKind, newDataKind]: changedChannels) {
            error << " (channel: " << c
                << ", oldDataKind: " << ToString(oldDataKind)
                << ", newDataKind: " << ToString(newDataKind)
                << ") ";
        }

        error << "]";
        return error;
    }

    if (oldChannelCount > 0) {
        // Resizing tablet: check new channels dataKind.

        using TChannelDesc = std::tuple<ui32, EChannelDataKind>;
        TVector<TChannelDesc> badNewChannels;

        for (ui32 c = oldChannelCount; c < newChannelCount; ++c) {
            const auto dataKind = static_cast<EChannelDataKind>(newConfig
                .GetExplicitChannelProfiles(c)
                .GetDataKind());

            if (dataKind != EChannelDataKind::Mixed) {
                badNewChannels.emplace_back(c, dataKind);
            }
        }

        if (badNewChannels) {
            auto error = TStringBuilder()
                << "it's allowed to add new channels with Mixed dataKind only [";

            for (const auto& [c, dataKind]: badNewChannels) {
                error << " (channel: " << c
                    << ", dataKind: " << ToString(dataKind)
                    << ") ";
            }

            error << "]";
            return error;
        }
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

NProto::TError ValidateShardList(
    const TStorageConfig& config,
    const google::protobuf::RepeatedPtrField<TString>& shardIds,
    const google::protobuf::RepeatedPtrField<TString>& newShardIds)
{
    if (newShardIds.size() < shardIds.size()) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "new shard list"
            " is smaller than prev shard list: "
            << newShardIds.size() << " < " << shardIds.size());
    }

    if (static_cast<ui32>(newShardIds.size()) > config.GetMaxShardCount()) {
        return MakeError(E_ARGUMENT, TStringBuilder() << "new shard list"
            " is bigger than limit: "
            << newShardIds.size() << " > " << config.GetMaxShardCount());
    }

    for (int i = 0; i < shardIds.size(); ++i) {
        if (shardIds[i] != newShardIds[i]) {
            return MakeError(E_ARGUMENT, TStringBuilder()
                << "shard change not allowed, pos=" << i
                << ", prev=" << shardIds[i] << ", new=" << newShardIds[i]);
        }
    }

    return {};
}

// A request sets the shard list or the topology, the other one is derived.
// TODO(#8034): switch to shard topology
void SyncShardIdsAndTopology(
    const NProtoPrivate::TShardTopology& currentTopology,
    google::protobuf::RepeatedPtrField<TString>& shardIds,
    NProtoPrivate::TShardTopology& topology)
{
    // If there is no topology then we assume shard ids a source of truth.
    if (topology.GetShards().empty()) {
        topology = currentTopology;
        RestoreShardTopology(shardIds, topology);
        return;
    }

    // Other way around we keep shard id synced for backward compatibility.
    shardIds.Clear();
    shardIds.Reserve(topology.ShardsSize());
    for (const auto& shard: topology.GetShards()) {
        *shardIds.Add() = shard.GetShardId();
    }
}

NProto::TError ValidateAndPrepareFastShardConfig(
    const NFastShard::IFileSystemShardPtr& fastShard,
    const NProto::TFileSystem& config,
    NProtoPrivate::TConfigureAsShardRequest& request)
{
    using TFSC = NCloud::NProto::NFastShard::TFastShardConfig;

    const TFSC& oldConfig = config.GetFastShardConfig();

    TFSC& newConfig = *request.MutableFastShardConfig();
    const bool hasNewConfig = newConfig.Config_case() != TFSC::CONFIG_NOT_SET;

    // No new config, just keep the existing one.
    if (!request.GetIsFastShard() && !hasNewConfig) {
        request.SetIsFastShard(config.GetIsFastShard());
        newConfig = oldConfig;
        return {};
    }

    if (config.GetIsFastShard() && !request.GetIsFastShard()) {
        return MakeError(E_ARGUMENT, "fast shard cannot be demoted");
    }

    if (!hasNewConfig) {
        return MakeError(E_ARGUMENT, "missing fast shard config");
    }

    if (oldConfig.Config_case() != TFSC::CONFIG_NOT_SET &&
        oldConfig.Config_case() != newConfig.Config_case())
    {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard config types mismatch: old "
                << static_cast<int>(oldConfig.Config_case()) << ", new "
                << static_cast<int>(newConfig.Config_case()));
    }

    // A stored persistent config fixes the page size. A first one may set it
    // explicitly or takes the block size otherwise.
    if (newConfig.HasPersistentConfig()) {
        auto& persistentConfig = *newConfig.MutablePersistentConfig();

        const ui32 newPageSize = persistentConfig.GetPageSize();
        if (newPageSize % DefaultBlockSize) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "fast shard page size " << newPageSize
                    << " is not a multiple of " << DefaultBlockSize);
        }

        // TODO-6957: find better way to handle this
        if (!oldConfig.HasPersistentConfig()) {
            if (!newPageSize) {
                persistentConfig.SetPageSize(config.GetBlockSize());
            }
        } else if (!newPageSize) {
            // preserve the existing page size.
            persistentConfig.SetPageSize(
                oldConfig.GetPersistentConfig().GetPageSize());
        } else if (newPageSize != oldConfig.GetPersistentConfig().GetPageSize()) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "fast shard config page size mismatch: old "
                    << oldConfig.GetPersistentConfig().GetPageSize()
                    << ", new " << newPageSize);
        }
    }

    return fastShard->ValidateConfigUpdate(oldConfig, newConfig);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleUpdateConfig(
    const TEvFileStore::TEvUpdateConfig::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        // external event
        MakeIntrusive<TCallContext>(GetFileSystemId()));
    requestInfo->StartedTs = ctx.Now();

    const ui64 txId = msg->Record.GetTxId();

    const auto& oldConfig = GetFileSystem();
    NProto::TFileSystem newConfig;
    Convert(msg->Record.GetConfig(), newConfig);

    if (!GetFileSystemId()) {
        // autosharding params are deliberately applied upon FS creation
        newConfig.SetAutomaticShardCreationEnabled(
            Config->GetAutomaticShardCreationEnabled());
        newConfig.SetShardAllocationUnit(Config->GetShardAllocationUnit());
        newConfig.SetGuestPosixAclEnabled(
            Config->GetGuestPosixAclEnabled());

        LOG_INFO(ctx,TFileStoreComponents::TABLET,
            "%s Starting tablet config initialization [txId: %d]"
            ", autosharding [%d, %lu]",
            LogTag.c_str(),
            txId,
            Config->GetAutomaticShardCreationEnabled(),
            Config->GetShardAllocationUnit());

        // First config update on tablet creation. No need to validate config.
        ExecuteTx<TUpdateConfig>(
            ctx,
            std::move(requestInfo),
            txId,
            std::move(newConfig));

        return;
    }

    // Setting the fields that schemeshard is not aware of.
    // RangeIdHasherType may be changed by SetRangeIdHasherType, it must never
    // change afterwards: the range id is a persisted key of the data tables.
    newConfig.SetRangeIdHasherType(oldConfig.GetRangeIdHasherType());
    // TODO(#8034): switch to shard topology
    *newConfig.MutableShardFileSystemIds() =
        oldConfig.GetShardFileSystemIds();
    *newConfig.MutableShardTopology() = oldConfig.GetShardTopology();
    newConfig.SetIsFastShard(oldConfig.GetIsFastShard());
    *newConfig.MutableFastShardConfig() = oldConfig.GetFastShardConfig();
    newConfig.SetShardNo(oldConfig.GetShardNo());
    newConfig.SetMainFileSystemId(oldConfig.GetMainFileSystemId());
    newConfig.SetAutomaticShardCreationEnabled(
        oldConfig.GetAutomaticShardCreationEnabled());
    newConfig.SetShardAllocationUnit(oldConfig.GetShardAllocationUnit());
    newConfig.SetDirectoryCreationInShardsEnabled(
        oldConfig.GetDirectoryCreationInShardsEnabled());
    newConfig.SetForceDirectoryCreationInShards(
        oldConfig.GetForceDirectoryCreationInShards());
    newConfig.SetStrictFileSystemSizeEnforcementEnabled(
        oldConfig.GetStrictFileSystemSizeEnforcementEnabled());
    newConfig.SetGuestPosixAclEnabled(
        oldConfig.GetGuestPosixAclEnabled());

    // Preserve the shard creation state across AlterFileStore/resize
    // UpdateConfig calls. Otherwise a retry could wipe the persisted bitmap and
    // reset the CAS version while the resize actor still needs them for
    // subsequent shard creation state updates.
    if (oldConfig.HasShardCreationState()) {
        *newConfig.MutableShardCreationState() =
            oldConfig.GetShardCreationState();
    }

    // Config update occured due to alter/resize.
    if (auto error = ValidateUpdateConfigRequest(oldConfig, newConfig)) {
        LOG_ERROR(ctx, TFileStoreComponents::TABLET,
            "%s Failed to update config [txId: %lu]: %s",
            LogTag.c_str(),
            txId,
            error.c_str());

        ReportTabletUpdateConfigError();

        using TResponse = TEvFileStore::TEvUpdateConfigResponse;
        auto response = std::make_unique<TResponse>();

        response->Record.SetTxId(txId);
        response->Record.SetOrigin(TabletID());
        // do not return ERROR code: it makes schemeshard verify
        response->Record.SetStatus(NKikimrFileStore::OK);

        NCloud::Reply(ctx, *requestInfo, std::move(response));
        return;
    }

    const ui64 oldBlockCount = oldConfig.GetBlocksCount();
    const ui64 newBlockCount = newConfig.GetBlocksCount();

    if (oldBlockCount > newBlockCount) {
        LOG_WARN(ctx, TFileStoreComponents::TABLET,
            "%s BlocksCount will be decreased %lu -> %lu [txId: %lu]",
            LogTag.c_str(),
            oldBlockCount,
            newBlockCount,
            txId);
    }

    ExecuteTx<TUpdateConfig>(
        ctx,
        std::move(requestInfo),
        txId,
        std::move(newConfig));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_UpdateConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUpdateConfig& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_UpdateConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TUpdateConfig& args)
{
    auto db = CreateIndexTabletDatabase(tx.DB);

    ApplyStorageConfigOverrides(
        ctx,
        args.FileSystem.GetCloudId(),
        args.FileSystem.GetFolderId(),
        args.FileSystem.GetFileSystemId());

    const auto config = BuildThrottlerConfig(
        *Config,
        args.FileSystem.GetPerformanceProfile());

    UpdateConfig(*db, *Config, args.FileSystem, config);
}

void TIndexTabletActor::CompleteTx_UpdateConfig(
    const TActorContext& ctx,
    TTxIndexTablet::TUpdateConfig& args)
{
    // update tablet id and stat counters w proper volume information
    UpdateLogTag();
    RegisterFileStore(ctx);
    RegisterStatCounters(ctx.Now());
    ResetThrottlingPolicy();

    LOG_DEBUG(ctx, TFileStoreComponents::TABLET,
        "%s Sending OK response for UpdateConfig with version=%u",
        LogTag.c_str(),
        args.FileSystem.GetVersion());

    auto response = std::make_unique<TEvFileStore::TEvUpdateConfigResponse>();
    response->Record.SetTxId(args.TxId);
    response->Record.SetOrigin(TabletID());
    response->Record.SetStatus(NKikimrFileStore::OK);

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleConfigureShards(
    const TEvIndexTablet::TEvConfigureShardsRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        // external event
        MakeIntrusive<TCallContext>(GetFileSystemId()));
    requestInfo->StartedTs = ctx.Now();

    SyncShardIdsAndTopology(
        GetFileSystem().GetShardTopology(),
        *msg->Record.MutableShardFileSystemIds(),
        *msg->Record.MutableShardTopology());
    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    const auto& newShardIds = msg->Record.GetShardFileSystemIds();

    NProto::TError error;
    if (!IsMainTablet() && !msg->Record.GetForce()) {
        error = MakeError(E_INVALID_STATE, TStringBuilder() << "can't configure"
            << " shards for a shard (ShardNo=" << GetFileSystem().GetShardNo()
            << ")");
    }

    if (!HasError(error) && !msg->Record.GetForce()) {
        error = ValidateShardList(*Config, shardIds, newShardIds);
    }

    if (!HasError(error) && !msg->Record.GetForce()) {
        error = ValidateShardTopology(
            GetFileSystem().GetShardTopology(),
            msg->Record.GetShardTopology());
    }

    if (error.GetCode() != S_OK) {
        auto response =
            std::make_unique<TEvIndexTablet::TEvConfigureShardsResponse>();
        *response->Record.MutableError() = std::move(error);

        NCloud::Reply(ctx, *requestInfo, std::move(response));
        return;
    }

    ExecuteTx<TConfigureShards>(
        ctx,
        std::move(requestInfo),
        std::move(msg->Record));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_ConfigureShards(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TConfigureShards& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_ConfigureShards(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TConfigureShards& args)
{
    Y_UNUSED(ctx);

    auto db = CreateIndexTabletDatabase(tx.DB);

    auto config = GetFileSystem();
    *config.MutableShardFileSystemIds() =
        std::move(*args.Request.MutableShardFileSystemIds());
    *config.MutableShardTopology() =
        std::move(*args.Request.MutableShardTopology());
    config.SetDirectoryCreationInShardsEnabled(
        args.Request.GetDirectoryCreationInShardsEnabled());
    config.SetForceDirectoryCreationInShards(
        args.Request.GetForceDirectoryCreationInShards());
    config.SetStrictFileSystemSizeEnforcementEnabled(
        args.Request.GetStrictFileSystemSizeEnforcementEnabled());

    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configuring shards in ExecuteTx_ConfigureShards, shards count: %zu",
        LogTag.c_str(),
        config.GetShardFileSystemIds().size());
    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configuring shards in ExecuteTx_ConfigureShards, target config: %s",
        LogTag.c_str(),
        config.ShortDebugString().c_str());

    UpdateConfig(*db, *Config, config, GetThrottlingConfig());
}

void TIndexTabletActor::CompleteTx_ConfigureShards(
    const TActorContext& ctx,
    TTxIndexTablet::TConfigureShards& args)
{
    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configured shards: %zu shards, %zu topology entries",
        LogTag.c_str(),
        GetFileSystem().GetShardFileSystemIds().size(),
        GetFileSystem().GetShardTopology().GetShards().size());

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configured shards, new shard list: %s, new file shard list: %s",
        LogTag.c_str(),
        JoinSeq(",", GetFileSystem().GetShardFileSystemIds()).c_str(),
        JoinSeq(",", GetFileShardIds(GetFileSystem())).c_str());

    auto response =
        std::make_unique<TEvIndexTablet::TEvConfigureShardsResponse>();

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Suiciding after shard reconfiguration to force clients to fetch"
        " a new shard list via CreateSession method",
        LogTag.c_str());

    Suicide(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TIndexTabletActor::HandleConfigureAsShard(
    const TEvIndexTablet::TEvConfigureAsShardRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        // external event
        MakeIntrusive<TCallContext>(GetFileSystemId()));
    requestInfo->StartedTs = ctx.Now();

    const ui32 currentShardNo = GetFileSystem().GetShardNo();
    SyncShardIdsAndTopology(
        GetFileSystem().GetShardTopology(),
        *msg->Record.MutableShardFileSystemIds(),
        *msg->Record.MutableShardTopology());
    const auto& shardIds = GetFileSystem().GetShardFileSystemIds();
    const auto& newShardIds = msg->Record.GetShardFileSystemIds();

    NProto::TError error;
    if (currentShardNo && currentShardNo != msg->Record.GetShardNo()) {
        error = MakeError(
            E_ARGUMENT,
            TStringBuilder() << "ShardNo change not allowed: "
                << currentShardNo << " != " << msg->Record.GetShardNo());
    }

    if (!HasError(error) && !msg->Record.GetForce()) {
        error = ValidateShardList(*Config, shardIds, newShardIds);
    }

    if (!HasError(error) && !msg->Record.GetForce()) {
        error = ValidateShardTopology(
            GetFileSystem().GetShardTopology(),
            msg->Record.GetShardTopology());
    }

    if (!HasError(error) && !msg->Record.GetForce()) {
        error = ValidateAndPrepareFastShardConfig(
            FastShard,
            GetFileSystem(),
            msg->Record);
    }

    if (error.GetCode() != S_OK) {
        auto response =
            std::make_unique<TEvIndexTablet::TEvConfigureAsShardResponse>();
        *response->Record.MutableError() = std::move(error);

        NCloud::Reply(ctx, *requestInfo, std::move(response));
        return;
    }

    ExecuteTx<TConfigureAsShard>(
        ctx,
        std::move(requestInfo),
        GetFileSystem().GetIsFastShard(),
        std::move(msg->Record));
}

////////////////////////////////////////////////////////////////////////////////

bool TIndexTabletActor::PrepareTx_ConfigureAsShard(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TConfigureAsShard& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TIndexTabletActor::ExecuteTx_ConfigureAsShard(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxIndexTablet::TConfigureAsShard& args)
{
    Y_UNUSED(ctx);

    auto db = CreateIndexTabletDatabase(tx.DB);

    auto config = GetFileSystem();
    config.SetShardNo(args.Request.GetShardNo());
    config.SetMainFileSystemId(args.Request.GetMainFileSystemId());
    *config.MutableShardFileSystemIds() =
        std::move(*args.Request.MutableShardFileSystemIds());
    *config.MutableShardTopology() =
        std::move(*args.Request.MutableShardTopology());
    config.SetDirectoryCreationInShardsEnabled(
        args.Request.GetDirectoryCreationInShardsEnabled());
    config.SetForceDirectoryCreationInShards(
        args.Request.GetForceDirectoryCreationInShards());
    config.SetStrictFileSystemSizeEnforcementEnabled(
        args.Request.GetStrictFileSystemSizeEnforcementEnabled());
    config.SetIsFastShard(args.Request.GetIsFastShard());
    *config.MutableFastShardConfig() =
        std::move(*args.Request.MutableFastShardConfig());

    UpdateConfig(*db, *Config, config, GetThrottlingConfig());
}

void TIndexTabletActor::CompleteTx_ConfigureAsShard(
    const TActorContext& ctx,
    TTxIndexTablet::TConfigureAsShard& args)
{
    LOG_INFO(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configured as shard, ShardNo: %u, shards: %zu, "
        "topology entries: %zu",
        LogTag.c_str(),
        args.Request.GetShardNo(),
        GetFileSystem().GetShardFileSystemIds().size(),
        GetFileSystem().GetShardTopology().GetShards().size());

    LOG_DEBUG(
        ctx,
        TFileStoreComponents::TABLET,
        "%s Configured as shard, ShardNo: %u, new shard list: %s"
        ", new file shard list: %s",
        LogTag.c_str(),
        args.Request.GetShardNo(),
        JoinSeq(",", GetFileSystem().GetShardFileSystemIds()).c_str(),
        JoinSeq(",", GetFileShardIds(GetFileSystem())).c_str());

    const bool broken = CurrentState == STATE_ADAPTER_BROKEN;
    if (!broken) {
        RegisterFileStore(ctx);
    }

    auto response =
        std::make_unique<TEvIndexTablet::TEvConfigureAsShardResponse>();

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));

    if (broken) {
        //
        // The running FastShard was created from the old config; only a
        // restart creates a new one from the repaired config and retries
        // its init.
        //

        LOG_INFO(
            ctx,
            TFileStoreComponents::TABLET,
            "%s Suiciding after reconfiguration in BROKEN state to retry"
            " FastShard init with the new config",
            LogTag.c_str());

        Suicide(ctx);
        return;
    }

    if (args.IsFastShard != GetFileSystem().GetIsFastShard()) {
        LOG_INFO(
            ctx,
            TFileStoreComponents::TABLET,
            "%s Suiciding after IsFastShard change, new value: %d",
            LogTag.c_str(),
            GetFileSystem().GetIsFastShard());

        Suicide(ctx);
    }
}

}   // namespace NCloud::NFileStore::NStorage
