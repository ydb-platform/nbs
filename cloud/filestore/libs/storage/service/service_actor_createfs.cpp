#include "service_actor.h"

#include "helpers.h"
#include "service_actor_fastshard.h"
#include "service_actor_multishard_configure.h"
#include "service_actor_multishard_create.h"
#include "service_actor_multishard_describe.h"
#include "service_private.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/core/helpers.h>
#include <cloud/filestore/libs/storage/core/model.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <cloud/storage/core/libs/actors/helpers.h>
#include <cloud/storage/core/libs/common/error.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/bitops.h>
#include <util/generic/utility.h>
#include <util/string/builder.h>

#include <memory>
#include <utility>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TShardCount
{
    ui32 Ordinary = 0;
    ui32 Fast = 0;
};

TResultOrError<ui32> GetFastShardCount(
    const TStorageConfig& config,
    const NProto::TCreateFileStoreRequest& request)
{
    if (request.GetFastShardCount() && !request.HasFastShardStorageKind()) {
        return MakeError(E_ARGUMENT, "fast shard count needs a storage kind");
    }

    if (!request.HasFastShardStorageKind()) {
        return 0;
    }

    const auto storageKind = request.GetFastShardStorageKind();
    if (!NCloud::NProto::NFastShard::EFastShardStorageKind_IsValid(storageKind)) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "invalid fast shard storage kind: "
                << static_cast<int>(storageKind));
    }

    if (request.HasFastShardCount() && !request.GetFastShardCount()) {
        return 0;
    }

    if (!config.GetDirectoryCreationInShardsEnabled()) {
        return MakeError(
            E_PRECONDITION_FAILED,
            "fast shards need directory creation in shards");
    }

    auto result = CalculateFastShardCount(
        config,
        request.GetBlocksCount(),
        request.GetBlockSize());
    if (HasError(result)) {
        return result.GetError();
    }

    const ui32 requiredFastShardCount = result.GetResult();
    ui32 count = request.GetFastShardCount();
    if (!count) {
        ui32 minCount = 0;
        if (config.GetAutomaticShardCreationEnabled()) {
            // MinFastShardCount applies only within the shards that
            // MaxShardCount leaves after the ordinary ones.
            ui32 ordinaryShardCount = 1;
            if (request.HasShardCount()) {
                ordinaryShardCount = request.GetShardCount();
            }

            ui32 maxShardCount = config.GetMaxShardCount();
            ui32 room = maxShardCount - Min(maxShardCount, ordinaryShardCount);
            minCount = Min(config.GetMinFastShardCount(), room);
        }

        count = Max(requiredFastShardCount, minCount);
    }

    if (count < requiredFastShardCount) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard count " << count
                << " cannot hold the filesystem, " << requiredFastShardCount
                << " needed");
    }

    // Directories live only in ordinary shards: at least one is needed.
    if (count >= config.GetMaxShardCount()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "fast shard count " << count
                << " leaves no room for an ordinary shard, the shard limit is "
                << config.GetMaxShardCount());
    }

    return count;
}

TResultOrError<ui32> GetOrdinaryShardCount(
    const TStorageConfig& config,
    const NProto::TCreateFileStoreRequest& request,
    ui32 fastShardCount)
{
    ui32 count = 0;
    if (request.HasShardCount()) {
        count = request.GetShardCount();
    } else {
        count = CalculateOrdinaryShardCount(
            config,
            request.GetBlocksCount(),
            request.GetBlockSize(),
            fastShardCount);
    }

    if (fastShardCount && !count) {
        return MakeError(
            E_ARGUMENT,
            "fast shards need a non-zero shard count");
    }

    return count;
}

TResultOrError<TShardCount> GetShardCount(
    const TStorageConfig& config,
    const NProto::TCreateFileStoreRequest& request)
{
    auto fastShardCount = GetFastShardCount(config, request);
    if (HasError(fastShardCount)) {
        return fastShardCount.GetError();
    }

    auto ordinaryShardCount = GetOrdinaryShardCount(
        config,
        request,
        fastShardCount.GetResult());
    if (HasError(ordinaryShardCount)) {
        return ordinaryShardCount.GetError();
    }

    TShardCount shardCount;
    shardCount.Fast = fastShardCount.GetResult();
    shardCount.Ordinary = ordinaryShardCount.GetResult();

    const ui64 total = static_cast<ui64>(shardCount.Ordinary) + shardCount.Fast;
    if (total > config.GetMaxShardCount()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "shard count " << total
                << " should not be bigger than " << config.GetMaxShardCount());
    }

    return shardCount;
}

TResultOrError<TShardCount> ValidateCreateFileSystemRequest(
    const TStorageConfig& config,
    const NProto::TCreateFileStoreRequest& request)
{
    const auto& fileSystemId = request.GetFileSystemId();
    if (!fileSystemId) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "missing file system identifier");
    }

    NProto::TError fileSystemIdError = ValidateFilesystemId(fileSystemId);
    if (HasError(fileSystemIdError)) {
        return fileSystemIdError;
    }

    const auto& cloudId = request.GetCloudId();
    if (!cloudId) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "missing cloud identifier");
    }

    const auto& folderId = request.GetFolderId();
    if (!folderId) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "missing folder identifier");
    }

    // The block arithmetic inside the tablet expects a power of 2.
    ui32 blockSize = request.GetBlockSize();
    if (!IsPowerOf2(blockSize) || blockSize < 4_KB || blockSize > 128_KB) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid block size: " << blockSize);
    }

    ui64 blocksCount = request.GetBlocksCount();
    if (!blocksCount || blockSize * blocksCount < 1_MB) {
        return MakeError(E_ARGUMENT, TStringBuilder()
            << "invalid blocks count: " << blocksCount);
    }

    return GetShardCount(config, request);
}

// Fails early on a create over an existing filesystem with
// other shard configuration before anything is created or allocated.
// Otherwise it doesn't prevent any races upon concurrent create requests.
NProto::TError CheckExistingShards(
    const NProtoPrivate::TGetFileSystemTopologyResponse& topology,
    const TMultiShardCreateConfig& config)
{
    if (topology.GetShardNo()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << config.FileSystemId.Quote() << " is a shard of "
                << topology.GetMainFileSystemId().Quote());
    }

    const auto existing = GetShardTopology(topology);
    if (existing.GetShards().empty()) {
        return {};
    }

    if (existing.ShardsSize() != config.ShardsToCreate.size()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << config.FileSystemId.Quote() << " has "
                << existing.ShardsSize() << " shards, "
                << config.ShardsToCreate.size() << " requested");
    }

    using NProtoPrivate::TShardTopology;
    for (ui32 i = 0; i < existing.ShardsSize(); ++i) {
        const auto& shard = existing.GetShards(i);
        const auto& planned = config.ShardsToCreate[i];
        if (shard.GetShardId() != planned.Config.GetFileSystemId() ||
            shard.GetType() != planned.Type)
        {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "shard " << shard.GetShardId().Quote() << " is "
                    << TShardTopology::EShardType_Name(shard.GetType()) << ", "
                    << planned.Config.GetFileSystemId().Quote() << " "
                    << TShardTopology::EShardType_Name(planned.Type)
                    << " requested");
        }
    }

    return {};
}

////////////////////////////////////////////////////////////////////////////////

class TCreateFileStoreActor final
    : public TActorBootstrapped<TCreateFileStoreActor>
{
private:
    const TStorageConfigPtr StorageConfig;
    const TRequestInfoPtr RequestInfo;
    const NProto::TCreateFileStoreRequest Request;
    const TShardCount ShardCount;

    TMultiShardCreateConfig ShardsConfig;
    TActorId Worker;

public:
    TCreateFileStoreActor(
        TStorageConfigPtr storageConfig,
        TRequestInfoPtr requestInfo,
        NProto::TCreateFileStoreRequest request,
        TShardCount shardCount);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void CreateMainFileStore(const TActorContext& ctx);
    void DescribeFileStore(const TActorContext& ctx);
    void CreateShards(const TActorContext& ctx);
    void ConfigureShards(
        const TActorContext& ctx,
        NProtoPrivate::TShardTopology topology);

    void HandleCreateFileStoreResponse(
        const TEvSSProxy::TEvCreateFileStoreResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleMultiShardDescribeResponse(
        const TEvServicePrivate::TEvMultiShardDescribeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleMultiShardCreateResponse(
        const TEvServicePrivate::TEvMultiShardCreateResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleMultiShardConfigureResponse(
        const TEvServicePrivate::TEvMultiShardConfigureResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(
        const TActorContext& ctx,
        const NProto::TError& error = {});
};

////////////////////////////////////////////////////////////////////////////////

TCreateFileStoreActor::TCreateFileStoreActor(
        TStorageConfigPtr storageConfig,
        TRequestInfoPtr requestInfo,
        NProto::TCreateFileStoreRequest request,
        TShardCount shardCount)
    : StorageConfig(std::move(storageConfig))
    , RequestInfo(std::move(requestInfo))
    , Request(std::move(request))
    , ShardCount(shardCount)
{}

void TCreateFileStoreActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);
    CreateMainFileStore(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TCreateFileStoreActor::CreateMainFileStore(const TActorContext& ctx)
{
    NKikimrFileStore::TConfig config;
    config.SetFileSystemId(Request.GetFileSystemId());
    config.SetProjectId(Request.GetProjectId());
    config.SetFolderId(Request.GetFolderId());
    config.SetCloudId(Request.GetCloudId());
    config.SetBlockSize(Request.GetBlockSize());
    config.SetBlocksCount(Request.GetBlocksCount());
    config.SetStorageMediaKind(Request.GetStorageMediaKind());
    config.SetRangeIdHasherType(1);

    if (ShardCount.Ordinary > 0) {
        auto fileStoreConfig = SetupMultiShardFileStorePerformanceAndChannels(
            *StorageConfig,
            config,
            Request.GetPerformanceProfile(),
            ShardCount.Ordinary + ShardCount.Fast);
        config = fileStoreConfig.MainFileSystemConfig;

        const auto& shardConfigs = fileStoreConfig.ShardConfigs;
        const auto fastShardsBegin = shardConfigs.end() - ShardCount.Fast;
        ShardsConfig.ShardsToCreate = ConvertToShardConfigs(
            {shardConfigs.begin(), fastShardsBegin},
            {fastShardsBegin, shardConfigs.end()},
            Request.GetFastShardStorageKind());

        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Will create filesystem: %u ordinary shards, %u fast shards",
            Request.GetFileSystemId().c_str(),
            ShardCount.Ordinary,
            ShardCount.Fast);
    } else {
        SetupFileStorePerformanceAndChannels(
            false,  // do not allocate mixed0 channel
            *StorageConfig,
            config,
            Request.GetPerformanceProfile());
    }

    ShardsConfig.FileSystemId = Request.GetFileSystemId();

    auto request = std::make_unique<TEvSSProxy::TEvCreateFileStoreRequest>(
        std::move(config));

    NCloud::Send(ctx, MakeSSProxyServiceId(), std::move(request));
}

void TCreateFileStoreActor::DescribeFileStore(const TActorContext& ctx)
{
    auto actor = CreateMultiShardDescribeActor(
        StorageConfig,
        SelfId(),
        Request.GetFileSystemId());
    Worker = NCloud::Register(ctx, std::move(actor));
}

void TCreateFileStoreActor::CreateShards(const TActorContext& ctx)
{
    auto actor = CreateMultiShardCreateActor(
        StorageConfig,
        SelfId(),
        std::move(ShardsConfig));
    Worker = NCloud::Register(ctx, std::move(actor));
}

void TCreateFileStoreActor::ConfigureShards(
    const TActorContext& ctx,
    NProtoPrivate::TShardTopology topology)
{
    TMultiShardConfigureConfig config;
    config.FileSystemId = Request.GetFileSystemId();
    config.Topology = std::move(topology);
    config.DirectoryCreationInShardsEnabled =
        StorageConfig->GetDirectoryCreationInShardsEnabled();
    config.StrictFileSystemSizeEnforcementEnabled =
        StorageConfig->GetStrictFileSystemSizeEnforcementEnabled();

    auto actor = CreateMultiShardConfigureActor(
        StorageConfig,
        SelfId(),
        std::move(config));
    Worker = NCloud::Register(ctx, std::move(actor));
}

////////////////////////////////////////////////////////////////////////////////

void TCreateFileStoreActor::HandleCreateFileStoreResponse(
    const TEvSSProxy::TEvCreateFileStoreResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Created main filesystem",
        Request.GetFileSystemId().c_str());

    // The main filesystem may have existed before this request.
    DescribeFileStore(ctx);
}

void TCreateFileStoreActor::HandleMultiShardDescribeResponse(
    const TEvServicePrivate::TEvMultiShardDescribeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    auto error = CheckExistingShards(msg->Topology, ShardsConfig);
    if (HasError(error)) {
        ReplyAndDie(ctx, error);
        return;
    }

    if (msg->ShardCreationState) {
        auto state = InitShardCreationState(
            *msg->ShardCreationState,
            ShardsConfig);
        if (HasError(state)) {
            ReplyAndDie(ctx, state.GetError());
            return;
        }

        ShardsConfig.State = state.ExtractResult();
    }

    if (ShardsConfig.ShardsToCreate.empty()) {
        // A filesystem without shards still gets the flags.
        if (StorageConfig->GetDirectoryCreationInShardsEnabled() ||
            StorageConfig->GetStrictFileSystemSizeEnforcementEnabled())
        {
            ConfigureShards(ctx, {});
            return;
        }

        // TODO: fill filestore info
        ReplyAndDie(ctx);
        return;
    }

    CreateShards(ctx);
}

void TCreateFileStoreActor::HandleMultiShardCreateResponse(
    const TEvServicePrivate::TEvMultiShardCreateResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    ConfigureShards(ctx, msg->Topology);
}

void TCreateFileStoreActor::HandleMultiShardConfigureResponse(
    const TEvServicePrivate::TEvMultiShardConfigureResponse::TPtr& ev,
    const TActorContext& ctx)
{
    // TODO: fill filestore info
    ReplyAndDie(ctx, ev->Get()->GetError());
}

////////////////////////////////////////////////////////////////////////////////

void TCreateFileStoreActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    NCloud::Send(ctx, Worker, std::make_unique<TEvents::TEvPoisonPill>());
    ReplyAndDie(ctx, MakeError(E_REJECTED, "request cancelled"));
}

void TCreateFileStoreActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Creating filesystem failed: %s",
            Request.GetFileSystemId().c_str(),
            FormatError(error).c_str());
    } else {
        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Created filesystem",
            Request.GetFileSystemId().c_str());
    }

    auto response =
        std::make_unique<TEvService::TEvCreateFileStoreResponse>(error);
    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

STFUNC(TCreateFileStoreActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvSSProxy::TEvCreateFileStoreResponse,
            HandleCreateFileStoreResponse);
        HFunc(
            TEvServicePrivate::TEvMultiShardDescribeResponse,
            HandleMultiShardDescribeResponse);
        HFunc(
            TEvServicePrivate::TEvMultiShardCreateResponse,
            HandleMultiShardCreateResponse);
        HFunc(
            TEvServicePrivate::TEvMultiShardConfigureResponse,
            HandleMultiShardConfigureResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE_WORKER,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TStorageServiceActor::HandleCreateFileStore(
    const TEvService::TEvCreateFileStoreRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        NProto::EStorageMediaKind::STORAGE_MEDIA_DEFAULT,
        StatsRegistry->GetRequestStats(),
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);

    auto shardCount = ValidateCreateFileSystemRequest(
        *StorageConfig,
        msg->Record);
    if (HasError(shardCount)) {
        const auto& error = shardCount.GetError();
        auto response = std::make_unique<TEvService::TEvCreateFileStoreResponse>(
            error);

        InFlightRequests->CompleteAndErase(
            ctx.Now(),
            error,
            *inflight,
            cookie);
        NCloud::Reply(ctx, *ev, std::move(response));
        return;
    }

    auto requestInfo = CreateRequestInfo(
        SelfId(),
        cookie,
        msg->CallContext);

    auto actor = std::make_unique<TCreateFileStoreActor>(
        StorageConfig,
        std::move(requestInfo),
        msg->Record,
        shardCount.GetResult());

    NCloud::Register(ctx, std::move(actor));
}

}   // namespace NCloud::NFileStore::NStorage
