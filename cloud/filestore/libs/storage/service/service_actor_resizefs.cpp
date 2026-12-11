#include "service_actor.h"

#include "helpers.h"
#include "service_actor_fastshard.h"
#include "service_actor_multishard_alter.h"
#include "service_actor_multishard_configure.h"
#include "service_actor_multishard_create.h"
#include "service_actor_multishard_describe.h"
#include "service_private.h"

#include <cloud/filestore/libs/diagnostics/profile_log_events.h>
#include <cloud/filestore/libs/storage/core/config.h>
#include <cloud/filestore/libs/storage/core/model.h>
#include <cloud/filestore/libs/storage/model/channel_data_kind.h>
#include <cloud/filestore/libs/storage/model/utils.h>

#include <cloud/fastshard/public/api/protos/shard.pb.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/maybe.h>
#include <util/generic/utility.h>
#include <util/generic/vector.h>
#include <util/string/builder.h>

#include <memory>
#include <optional>
#include <utility>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TResizePlan
{
    // The filesystem and the shards that are resized with it.
    TMultiShardFileStoreConfig Alter;
    std::optional<TMultiShardCreateConfig> Create;
    std::optional<TMultiShardConfigureConfig> Configure;
};

using TDescribeResponse = TEvServicePrivate::TMultiShardDescribeResponse;

// The shards of the filesystem. A shard has none of its own.
struct TExistingShards
{
    NProtoPrivate::TShardTopology Topology;
    ui32 OrdinaryCount = 0;
    ui32 FastCount = 0;
    ui64 FastBlocksCount = 0;
    std::optional<NCloud::NProto::NFastShard::EFastShardStorageKind>
        FastStorageKind;
};

// The shards that the request adds.
struct TNewShards
{
    ui64 OrdinaryCount = 0;
    ui64 FastCount = 0;
};

// A filesystem with the legacy mixed0 channel keeps it and gets no new shards.
bool HasMixed0Channel(const NKikimrFileStore::TConfig& config)
{
    Y_ABORT_UNLESS(config.ExplicitChannelProfilesSize() >= 4);
    const auto dataKind = static_cast<EChannelDataKind>(
        config.GetExplicitChannelProfiles(3).GetDataKind());
    return dataKind == EChannelDataKind::Mixed0;
}

////////////////////////////////////////////////////////////////////////////////
// The steps of the resize, see doc/filestore/design/create_resize_flow.md.
// This actor builds the plan and runs the steps one after another. Each step
// except the plan runs in its own actor.
// 1. Describe (TMultiShardDescribeActor). Describe the main filestore, read
// the saved shard creation state, get the filesystem topology and describe
// the shards: we need their config versions in case we resize them.
// 2. Build the plan. Using the request and the data from the previous step,
// validate the request and calculate all parameters of the transformation:
// the new configs, the shards to create and to configure. A rejected request
// changes nothing.
// 3. Alter (TMultiShardAlterActor). Alter (actually resize) the main
// filestore, then the shards if the filesystem size enforcement is strict.
// 4. Create shards if needed (TMultiShardCreateActor). Allocate devices for
// the new fast shards. The created shards are saved in the main tablet: a
// retry of the request skips them.
// 5. Configure (TMultiShardConfigureActor) if new shards were created or the
// request enables strict size enforcement or directory creation in shards.
// Done in two phases: the newly created shards first, the pre-existing shards
// next. The main filestore is configured last and uses the new shards only
// after that.
// If MaxShardManagementRequestsInFlight is non-zero, every step caps the
// number of its in-flight shard requests, emitting a new request on each
// response. If it is zero, a step sends the requests for all shards at once
// and the created shards are not saved.
// A direct shard resize request runs only steps 1-3.

class TResizeFileStoreActor final
    : public TActorBootstrapped<TResizeFileStoreActor>
{
private:
    // A copy: the filesystem state patches it for this request only.
    const TStorageConfigPtr StorageConfig;
    const TRequestInfoPtr RequestInfo;
    const NProto::TResizeFileStoreRequest Request;
    const TMaybe<ui32> ExplicitOrdinaryShardCount;
    const TMaybe<ui32> ExplicitFastShardCount;

    TResizePlan Plan;

    TActorId Worker;

public:
    TResizeFileStoreActor(
        const TStorageConfig& storageConfig,
        TRequestInfoPtr requestInfo,
        NProto::TResizeFileStoreRequest request);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void CreateShards(const TActorContext& ctx);
    void ConfigureShards(const TActorContext& ctx);

    void PatchStorageConfig(
        const NProtoPrivate::TGetFileSystemTopologyResponse& topology);

    TResultOrError<TResizePlan> BuildPlan(
        const TActorContext& ctx,
        const TDescribeResponse& described) const;

    TResultOrError<TResizePlan> BuildShardPlan(
        const TDescribeResponse& described) const;

    NProto::TError CheckBlocksCount(const TDescribeResponse& described) const;

    TResultOrError<TExistingShards> CollectExistingShards(
        const NProtoPrivate::TGetFileSystemTopologyResponse& topology,
        ui32 blockSize) const;

    TResultOrError<TNewShards> CalculateNewShards(
        const TDescribeResponse& described,
        const TExistingShards& existing) const;

    TResultOrError<TMultiShardFileStoreConfig> BuildFileStoreConfig(
        const TDescribeResponse& described,
        const TExistingShards& existing,
        const TNewShards& newShards) const;

    TResultOrError<TMultiShardFileStoreConfig> SetupFileStoreConfig(
        const TDescribeResponse& described,
        ui32 shardCount) const;

    TVector<NKikimrFileStore::TConfig> BuildShardConfigs(
        const TVector<NKikimrFileStore::TConfig>& shardConfigs) const;

    TMultiShardCreateConfig MakeCreateConfig(
        const TExistingShards& existing,
        const TNewShards& newShards,
        const TVector<NKikimrFileStore::TConfig>& shardConfigs) const;

    TMultiShardConfigureConfig MakeConfigureConfig(
        const NProtoPrivate::TGetFileSystemTopologyResponse& topology,
        const TExistingShards& existing) const;

    void HandleMultiShardDescribeResponse(
        const TEvServicePrivate::TEvMultiShardDescribeResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleMultiShardAlterResponse(
        const TEvServicePrivate::TEvMultiShardAlterResponse::TPtr& ev,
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

TResizeFileStoreActor::TResizeFileStoreActor(
        const TStorageConfig& storageConfig,
        TRequestInfoPtr requestInfo,
        NProto::TResizeFileStoreRequest request)
    : StorageConfig(std::make_shared<TStorageConfig>(storageConfig))
    , RequestInfo(std::move(requestInfo))
    , Request(std::move(request))
    , ExplicitOrdinaryShardCount(
          Request.HasShardCount()
              ? TMaybe<ui32>(Request.GetShardCount())
              : Nothing())
    , ExplicitFastShardCount(
          Request.HasFastShardCount()
              ? TMaybe<ui32>(Request.GetFastShardCount())
              : Nothing())
{}

void TResizeFileStoreActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    auto actor = CreateMultiShardDescribeActor(
        StorageConfig,
        SelfId(),
        Request.GetFileSystemId());
    Worker = NCloud::Register(ctx, std::move(actor));
}

////////////////////////////////////////////////////////////////////////////////

void TResizeFileStoreActor::HandleMultiShardDescribeResponse(
    const TEvServicePrivate::TEvMultiShardDescribeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    PatchStorageConfig(msg->Topology);

    auto plan = BuildPlan(ctx, *msg);
    if (HasError(plan)) {
        ReplyAndDie(ctx, plan.GetError());
        return;
    }

    Plan = plan.ExtractResult();

    auto actor = CreateMultiShardAlterActor(
        StorageConfig,
        SelfId(),
        Plan.Alter);

    Worker = NCloud::Register(ctx, std::move(actor));
}

void TResizeFileStoreActor::PatchStorageConfig(
    const NProtoPrivate::TGetFileSystemTopologyResponse& topology)
{
    NProto::TStorageConfig patch;
    patch.SetStrictFileSystemSizeEnforcementEnabled(
        Request.GetEnableStrictFileSystemSizeEnforcement() ||
        topology.GetStrictFileSystemSizeEnforcementEnabled());
    patch.SetMaxShardCount(topology.GetMaxShardCount());
    StorageConfig->Merge(patch);
}

TResultOrError<TResizePlan> TResizeFileStoreActor::BuildPlan(
    const TActorContext& ctx,
    const TDescribeResponse& described) const
{
    if (described.Topology.GetShardNo()) {
        return BuildShardPlan(described);
    }

    if (auto error = CheckBlocksCount(described); HasError(error)) {
        return error;
    }

    auto existingShards = CollectExistingShards(
        described.Topology,
        described.Config.MainFileSystemConfig.GetBlockSize());
    if (HasError(existingShards)) {
        return existingShards.GetError();
    }

    const auto& existing = existingShards.GetResult();
    auto newShards = CalculateNewShards(described, existing);
    if (HasError(newShards)) {
        return newShards.GetError();
    }

    auto fileStoreConfig = BuildFileStoreConfig(
        described,
        existing,
        newShards.GetResult());

    if (HasError(fileStoreConfig)) {
        return fileStoreConfig.GetError();
    }

    const auto& shardConfigs = fileStoreConfig.GetResult().ShardConfigs;
    const ui64 fastShardCount = existing.FastCount
        + newShards.GetResult().FastCount;

    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Will resize filesystem: blocks %lu -> %lu, "
        "shards %u -> %lu, fast shards %u -> %lu",
        Request.GetFileSystemId().c_str(),
        described.Config.MainFileSystemConfig.GetBlocksCount(),
        Request.GetBlocksCount(),
        existing.OrdinaryCount,
        shardConfigs.size() - fastShardCount,
        existing.FastCount,
        fastShardCount);

    TResizePlan plan;
    plan.Alter.MainFileSystemConfig = fileStoreConfig
        .GetResult()
        .MainFileSystemConfig;

    if (StorageConfig->GetStrictFileSystemSizeEnforcementEnabled()) {
        plan.Alter.ShardConfigs = BuildShardConfigs(
            described.Config.ShardConfigs);
    }

    auto createConfig = MakeCreateConfig(
        existing,
        newShards.GetResult(),
        shardConfigs);

    // An unfinished creation of other shards rejects the request, even if it
    // creates none.
    if (described.ShardCreationState) {
        auto state = InitShardCreationState(
            *described.ShardCreationState,
            createConfig);
        if (HasError(state)) {
            return state.GetError();
        }

        createConfig.State = state.ExtractResult();
    }

    const bool hasNewShards = shardConfigs.size()
        > existing.Topology.ShardsSize();
    if (hasNewShards) {
        plan.Create = std::move(createConfig);
    }

    if (hasNewShards ||
        Request.GetEnableStrictFileSystemSizeEnforcement() ||
        Request.GetEnableDirectoryCreationInShards())
    {
        plan.Configure = MakeConfigureConfig(described.Topology, existing);
    }

    return plan;
}

// A shard is resized alone: it has no shards of its own.
TResultOrError<TResizePlan> TResizeFileStoreActor::BuildShardPlan(
    const TDescribeResponse& described) const
{
    if (ExplicitOrdinaryShardCount.GetOrElse(0) ||
        ExplicitFastShardCount.GetOrElse(0))
    {
        return MakeError(E_ARGUMENT, "Cannot add shards to a shard");
    }

    auto fileStoreConfig = SetupFileStoreConfig(described, 0);
    if (HasError(fileStoreConfig)) {
        return fileStoreConfig.GetError();
    }

    if (StorageConfig->GetStrictFileSystemSizeEnforcementEnabled()) {
        return MakeError(
            E_ARGUMENT,
            "Cannot change shard size if "
            "'StrictFileSystemSizeEnforcementEnabled'");
    }

    // A fast shard keeps the size its devices were allocated for.
    const auto siblings = GetShardTopology(described.Topology);
    const ui32 shardIndex = described.Topology.GetShardNo() - 1;
    bool fastShard = false;
    if (shardIndex < siblings.ShardsSize()) {
        const auto type = siblings.GetShards(shardIndex).GetType();
        fastShard = type == NProtoPrivate::TShardTopology::E_FASTSHARD;
    }

    if (fastShard) {
        return MakeError(E_ARGUMENT, "Cannot resize fast shard");
    }

    TResizePlan plan;
    plan.Alter.MainFileSystemConfig = fileStoreConfig
        .GetResult()
        .MainFileSystemConfig;
    return plan;
}

NProto::TError TResizeFileStoreActor::CheckBlocksCount(
    const TDescribeResponse& described) const
{
    const auto& mainConfig = described.Config.MainFileSystemConfig;
    if (mainConfig.GetBlocksCount() > Request.GetBlocksCount() &&
        !Request.GetForce())
    {
        return MakeError(E_ARGUMENT, "Cannot decrease filestore size");
    }

    return {};
}

TResultOrError<TExistingShards> TResizeFileStoreActor::CollectExistingShards(
    const NProtoPrivate::TGetFileSystemTopologyResponse& topology,
    ui32 blockSize) const
{
    TExistingShards existing;
    existing.Topology = GetShardTopology(topology);

    for (const auto& shard: existing.Topology.GetShards()) {
        if (shard.GetType() != NProtoPrivate::TShardTopology::E_FASTSHARD) {
            ++existing.OrdinaryCount;
            continue;
        }

        const auto& config = shard.GetFastShardConfig().GetPersistentConfig();
        if (config.GetStorageGroups().empty()) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "fast shard " << shard.GetShardId()
                    << " has no storage group");
        }

        ++existing.FastCount;
        existing.FastBlocksCount +=
            config.GetExpectedGroupCapacity() / blockSize;

        for (const auto& storageGroup: config.GetStorageGroups()) {
            const auto storageKind = storageGroup.GetType();
            if (existing.FastStorageKind &&
                storageKind != *existing.FastStorageKind)
            {
                return MakeError(
                    E_INVALID_STATE,
                    TStringBuilder()
                        << "fast shard " << shard.GetShardId()
                        << " has storage kind "
                        << EFastShardStorageKind_Name(storageKind)
                        << ", the other fast shards have "
                        << EFastShardStorageKind_Name(
                            *existing.FastStorageKind));
            }

            existing.FastStorageKind = storageKind;
        }
    }

    return existing;
}

TResultOrError<TNewShards> TResizeFileStoreActor::CalculateNewShards(
    const TDescribeResponse& described,
    const TExistingShards& existing) const
{
    TNewShards newShards;

    if (ExplicitOrdinaryShardCount.Defined()) {
        if (*ExplicitOrdinaryShardCount < existing.OrdinaryCount) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Cannot decrease number of shards: current="
                    << existing.OrdinaryCount
                    << ", requested=" << *ExplicitOrdinaryShardCount);
        }

        newShards.OrdinaryCount = *ExplicitOrdinaryShardCount
            - existing.OrdinaryCount;
    }

    // Explicit 0 doesn't change fast shard count in any way.
    if (ExplicitFastShardCount.GetOrElse(0) && !existing.FastCount) {
        return MakeError(
            E_ARGUMENT,
            "Cannot add fast shards to a filesystem created without them");
    }

    const ui64 blocksCount = Request.GetBlocksCount();
    const ui32 blockSize = described.Config.MainFileSystemConfig.GetBlockSize();
    ui32 maxShardCount = described.Topology.GetMaxShardCount();

    if (existing.FastCount) {
        // The fast shards that the part of the filesystem over the existing
        // fast shard capacity needs.
        ui64 missingBlocksCount = blocksCount
            - Min(blocksCount, existing.FastBlocksCount);

        ui64 requiredFastCount = 0;
        if (missingBlocksCount) {
            auto required = CalculateFastShardCount(
                *StorageConfig,
                missingBlocksCount,
                blockSize);
            if (HasError(required)) {
                return required.GetError();
            }

            requiredFastCount = required.GetResult();
        }

        newShards.FastCount = requiredFastCount;

        // MinFastShardCount applies only within the room under the limit.
        ui64 shardCount = existing.Topology.ShardsSize()
            + newShards.OrdinaryCount;

        ui64 minFastCount = 0;
        ui64 room = maxShardCount - Min<ui64>(maxShardCount, shardCount);

        // A broken config fails the resize only if it adds fast shards.
        auto configError = ValidateFastShardConfig(*StorageConfig, blockSize);
        if (StorageConfig->GetAutomaticShardCreationEnabled() &&
            !HasError(configError))
        {
            minFastCount = Min<ui64>(
                StorageConfig->GetMinFastShardCount(),
                existing.FastCount + room);
        }

        if (existing.FastCount + newShards.FastCount < minFastCount) {
            newShards.FastCount = minFastCount - existing.FastCount;
        }

        if (ExplicitFastShardCount.Defined()) {
            ui64 fastCount = *ExplicitFastShardCount;
            if (!fastCount) {
                fastCount = existing.FastCount;
            }

            if (fastCount < existing.FastCount) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "Cannot decrease number of fast shards: current="
                        << existing.FastCount
                        << ", requested=" << fastCount);
            }

            newShards.FastCount = fastCount - existing.FastCount;
            if (newShards.FastCount < requiredFastCount) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "fast shard count " << fastCount
                        << " cannot hold the filesystem, "
                        << existing.FastCount + requiredFastCount
                        << " needed");
            }
        }

        if (HasError(configError) && newShards.FastCount) {
            return configError;
        }
    }

    bool mixed0 = HasMixed0Channel(described.Config.MainFileSystemConfig);
    if (!ExplicitOrdinaryShardCount.Defined() && !mixed0) {
        ui32 fastCount = existing.FastCount + newShards.FastCount;
        ui64 ordinaryCount = CalculateOrdinaryShardCount(
            *StorageConfig,
            blocksCount,
            blockSize,
            fastCount);

        if (existing.OrdinaryCount < ordinaryCount) {
            newShards.OrdinaryCount = ordinaryCount - existing.OrdinaryCount;
        }

        // More shards than the automatic count is an error, except for strict
        // filesystems and filesystems with fast shards: they keep the shards.
        if (ordinaryCount < existing.OrdinaryCount &&
            StorageConfig->GetAutomaticShardCreationEnabled() &&
            !StorageConfig->GetStrictFileSystemSizeEnforcementEnabled() &&
            !existing.FastCount)
        {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Cannot decrease number of shards: current="
                    << existing.OrdinaryCount
                    << ", requested=" << ordinaryCount);
        }
    }

    // Only the shards that the request adds are checked against the limit.
    ui64 existingShardCount = existing.Topology.ShardsSize();
    ui64 totalShardCount = existingShardCount
        + newShards.OrdinaryCount
        + newShards.FastCount;

    if (totalShardCount > existingShardCount && totalShardCount > maxShardCount) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder()
                << "shard count " << totalShardCount
                << " should not be bigger than " << maxShardCount);
    }

    if (mixed0) {
        return TNewShards{};
    }

    return newShards;
}

auto TResizeFileStoreActor::BuildFileStoreConfig(
    const TDescribeResponse& described,
    const TExistingShards& existing,
    const TNewShards& newShards) const
    -> TResultOrError<TMultiShardFileStoreConfig>
{
    const ui32 existingShardCount = existing.Topology.ShardsSize();
    const ui32 shardCount = existingShardCount
        + newShards.OrdinaryCount
        + newShards.FastCount;

    auto result = SetupFileStoreConfig(described, shardCount);
    if (HasError(result)) {
        return result.GetError();
    }

    auto fileStoreConfig = result.ExtractResult();
    if (fileStoreConfig.ShardConfigs.size() < existingShardCount) {
        // Reachable only with the legacy mixed0 channel: it gets no shards.
        if (!StorageConfig->GetStrictFileSystemSizeEnforcementEnabled() ||
            ExplicitOrdinaryShardCount.Defined())
        {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "Cannot decrease number of shards: current="
                    << existingShardCount << ", requested="
                    << fileStoreConfig.ShardConfigs.size());
        }

        // A strict filesystem keeps its shards, each of the filesystem size.
        fileStoreConfig = SetupMultiShardFileStorePerformanceAndChannels(
            *StorageConfig,
            fileStoreConfig.MainFileSystemConfig,
            Request.GetPerformanceProfile(),
            existingShardCount);
    }

    for (ui32 i = 0; i < existingShardCount; ++i) {
        const auto& shardId = existing.Topology.GetShards(i).GetShardId();
        const auto& targetShardId = fileStoreConfig.ShardConfigs[i]
            .GetFileSystemId();

        if (shardId != targetShardId) {
            return MakeError(
                E_INVALID_STATE,
                TStringBuilder()
                    << "Shard FileSystemId mismatch at pos " << i << ": "
                    << shardId << " != " << targetShardId);
        }
    }

    return fileStoreConfig;
}

auto TResizeFileStoreActor::SetupFileStoreConfig(
    const TDescribeResponse& described,
    ui32 shardCount) const
    -> TResultOrError<TMultiShardFileStoreConfig>
{
    if (auto error = CheckBlocksCount(described); HasError(error)) {
        return error;
    }

    const auto& mainConfig = described.Config.MainFileSystemConfig;
    const bool allocateMixed0 = HasMixed0Channel(mainConfig);

    auto targetConfig = mainConfig;
    targetConfig.SetBlocksCount(Request.GetBlocksCount());

    TMultiShardFileStoreConfig result;
    if (!allocateMixed0 && shardCount > 0) {
        result = SetupMultiShardFileStorePerformanceAndChannels(
            *StorageConfig,
            targetConfig,
            Request.GetPerformanceProfile(),
            shardCount);
    } else {
        SetupFileStorePerformanceAndChannels(
            allocateMixed0,
            *StorageConfig,
            targetConfig,
            Request.GetPerformanceProfile());
        result.MainFileSystemConfig = targetConfig;
    }

    if (const auto version = Request.GetConfigVersion()) {
        result.MainFileSystemConfig.SetVersion(version);
    }

    return result;
}

// The shards of a strict filesystem have the filesystem size.
TVector<NKikimrFileStore::TConfig> TResizeFileStoreActor::BuildShardConfigs(
    const TVector<NKikimrFileStore::TConfig>& shardConfigs) const
{
    TVector<NKikimrFileStore::TConfig> result;
    for (auto shardConfig: shardConfigs) {
        const ui64 version = shardConfig.GetVersion();
        shardConfig.SetBlocksCount(Request.GetBlocksCount());
        // A described shard can have more channels than the calculated ones.
        SetupFileStorePerformanceAndChannels(
            false,   // allocateMixed0Channel
            *StorageConfig,
            shardConfig,
            Request.GetPerformanceProfile());
        shardConfig.SetVersion(version);
        result.push_back(std::move(shardConfig));
    }

    return result;
}

TMultiShardCreateConfig TResizeFileStoreActor::MakeCreateConfig(
    const TExistingShards& existing,
    const TNewShards& newShards,
    const TVector<NKikimrFileStore::TConfig>& shardConfigs) const
{
    TMultiShardCreateConfig config;
    config.FileSystemId = Request.GetFileSystemId();
    config.ExistingShardCount = existing.Topology.ShardsSize();

    // The new fast shards are the last ones.
    const auto newShardsBegin = shardConfigs.begin()
        + config.ExistingShardCount;

    const auto fastShardsBegin = shardConfigs.end() - newShards.FastCount;
    config.ShardsToCreate = ConvertToShardConfigs(
        {newShardsBegin, fastShardsBegin},
        {fastShardsBegin, shardConfigs.end()},
        existing.FastStorageKind);
    return config;
}

TMultiShardConfigureConfig TResizeFileStoreActor::MakeConfigureConfig(
    const NProtoPrivate::TGetFileSystemTopologyResponse& topology,
    const TExistingShards& existing) const
{
    TMultiShardConfigureConfig config;
    config.FileSystemId = Request.GetFileSystemId();
    config.Topology = existing.Topology;
    config.ExistingShardCount = existing.Topology.ShardsSize();
    config.DirectoryCreationInShardsEnabled =
        Request.GetEnableDirectoryCreationInShards() ||
        topology.GetDirectoryCreationInShardsEnabled();

    config.ForceDirectoryCreationInShards =
        Request.GetForceDirectoryCreationInShards() ||
        topology.GetForceDirectoryCreationInShards();

    config.StrictFileSystemSizeEnforcementEnabled =
        StorageConfig->GetStrictFileSystemSizeEnforcementEnabled();

    return config;
}

////////////////////////////////////////////////////////////////////////////////

void TResizeFileStoreActor::HandleMultiShardAlterResponse(
    const TEvServicePrivate::TEvMultiShardAlterResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    if (Plan.Create) {
        CreateShards(ctx);
        return;
    }

    if (Plan.Configure) {
        ConfigureShards(ctx);
        return;
    }

    ReplyAndDie(ctx);
}

void TResizeFileStoreActor::CreateShards(const TActorContext& ctx)
{
    auto actor = CreateMultiShardCreateActor(
        StorageConfig,
        SelfId(),
        std::move(*Plan.Create));
    Worker = NCloud::Register(ctx, std::move(actor));
}

void TResizeFileStoreActor::HandleMultiShardCreateResponse(
    const TEvServicePrivate::TEvMultiShardCreateResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    if (Plan.Configure) {
        Plan.Configure->Topology.MergeFrom(msg->Topology);
        ConfigureShards(ctx);
        return;
    }

    ReplyAndDie(ctx);
}

void TResizeFileStoreActor::ConfigureShards(const TActorContext& ctx)
{
    auto actor = CreateMultiShardConfigureActor(
        StorageConfig,
        SelfId(),
        std::move(*Plan.Configure));
    Worker = NCloud::Register(ctx, std::move(actor));
}

void TResizeFileStoreActor::HandleMultiShardConfigureResponse(
    const TEvServicePrivate::TEvMultiShardConfigureResponse::TPtr& ev,
    const TActorContext& ctx)
{
    ReplyAndDie(ctx, ev->Get()->GetError());
}

////////////////////////////////////////////////////////////////////////////////

void TResizeFileStoreActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    NCloud::Send(ctx, Worker, std::make_unique<TEvents::TEvPoisonPill>());
    ReplyAndDie(ctx, MakeError(E_REJECTED, "request cancelled"));
}

void TResizeFileStoreActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Resizing filesystem failed: %s",
            Request.GetFileSystemId().c_str(),
            FormatError(error).c_str());
    } else {
        LOG_INFO(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Resized filesystem",
            Request.GetFileSystemId().c_str());
    }

    NCloud::Reply(
        ctx,
        *RequestInfo,
        std::make_unique<TEvService::TEvResizeFileStoreResponse>(error));
    Die(ctx);
}

STFUNC(TResizeFileStoreActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);

        HFunc(
            TEvServicePrivate::TEvMultiShardDescribeResponse,
            HandleMultiShardDescribeResponse);
        HFunc(
            TEvServicePrivate::TEvMultiShardAlterResponse,
            HandleMultiShardAlterResponse);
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

void TStorageServiceActor::HandleResizeFileStore(
    const TEvService::TEvResizeFileStoreRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    auto [cookie, inflight] = CreateInFlightRequest(
        TRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        NProto::EStorageMediaKind::STORAGE_MEDIA_DEFAULT,
        StatsRegistry->GetRequestStats(),
        ctx.Now());

    InitProfileLogRequestInfo(inflight->AccessProfileLogRequest(), msg->Record);

    auto requestInfo = CreateRequestInfo(SelfId(), cookie, msg->CallContext);

    NCloud::Register(
        ctx,
        std::make_unique<TResizeFileStoreActor>(
            *StorageConfig,
            std::move(requestInfo),
            msg->Record));
}

}   // namespace NCloud::NFileStore::NStorage
