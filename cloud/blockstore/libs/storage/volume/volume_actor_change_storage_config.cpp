#include "volume_actor.h"

#include "volume_database.h"

#include <cloud/blockstore/libs/storage/core/block_digest_factory.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

////////////////////////////////////////////////////////////////////////////////

bool TVolumeActor::HasStorageConfigPatch() const
{
    return StorageConfigPatch != nullptr;
}

NProto::TStorageServiceConfig TVolumeActor::MakePrivateStorageServiceConfig() const
{
    auto config = *GlobalLastStorageConfig->GetStorageConfigProto();
    config.MergeFrom(*StorageConfigPatch);
    return config;
}

void TVolumeActor::SetStorageConfigPatch(NProto::TStorageServiceConfig patch)
{
    StorageConfigPatch =
        patch.ByteSizeLong() != 0
            ? std::make_unique<NProto::TStorageServiceConfig>(std::move(patch))
            : nullptr;
    if (HasStorageConfigPatch()) {
        PrivateStorageConfig = std::make_shared<TStorageConfig>(
            MakePrivateStorageServiceConfig(),
            GlobalLastStorageConfig->GetFeaturesConfig(),
            GlobalLiveStorageConfig->GetControls());
        Config = PrivateStorageConfig;
    } else {
        PrivateStorageConfig.reset();
        Config = GlobalLiveStorageConfig;
    }

    if (State) {
        State->SetStorageConfig(Config);
    }
}

void TVolumeActor::HandleStorageConfigChanged(
    const TEvConfigsManager::TEvConfigChanged::TPtr& ev,
    const TActorContext& ctx)
{
    // Retain this update's global base for subsequent local patch changes.
    GlobalLiveStorageConfig = ev->Get()->Config->GetLiveStorageConfig();
    GlobalLastStorageConfig = ev->Get()->Config->GetStorageConfig();

    // Reapply the patch only to the volume-owned configuration. The shared
    // global object already receives updates independently of this actor.
    if (HasStorageConfigPatch()) {
        PrivateStorageConfig->SetRwStorageAndFeaturesConfig(
            MakePrivateStorageServiceConfig(),
            GlobalLastStorageConfig->GetFeaturesConfig());
    } else {
        Config = GlobalLiveStorageConfig;
    }

    SendStorageConfigChanged(ctx);
}

void TVolumeActor::SendStorageConfigChanged(const TActorContext& ctx)
{
    // Leave delivery during initialization to the partition startup path.
    if (!State || CurrentState != STATE_WORK) {
        return;
    }

    for (const auto actorId: State->GetStorageConfigRecipients()) {
        ctx.Send(actorId, new TEvVolume::TEvStorageConfigChanged());
    }
}

bool TVolumeActor::PrepareChangeStorageConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TChangeStorageConfig& args)
{
    Y_UNUSED(ctx);

    TVolumeDatabase db(tx.DB);
    if (args.MergeWithStorageConfigFromVolumeDB) {
        return db.ReadStorageConfig(args.StorageConfigFromDB);
    }
    return true;
}

void TVolumeActor::ExecuteChangeStorageConfig(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TChangeStorageConfig& args)
{
    Y_UNUSED(ctx);

    TVolumeDatabase db(tx.DB);
    if (args.StorageConfigFromDB.Defined()) {
        args.ResultStorageConfig = std::move(*args.StorageConfigFromDB);
    }
    args.ResultStorageConfig.MergeFrom(args.StorageConfigNew);
    db.WriteStorageConfig(args.ResultStorageConfig);
}

void TVolumeActor::CompleteChangeStorageConfig(
    const TActorContext& ctx,
    TTxVolume::TChangeStorageConfig& args)
{
    auto response =
        std::make_unique<TEvVolume::TEvChangeStorageConfigResponse>();
    *response->Record.MutableStorageConfig() = args.ResultStorageConfig;

    LWTRACK(
        ResponseSent_Volume,
        args.RequestInfo->CallContext->LWOrbit,
        "ChangeStorageConfig",
        args.RequestInfo->CallContext->RequestId);

    SetStorageConfigPatch(std::move(args.ResultStorageConfig));

    // Recreate BlockDigestGenerator with the updated configuration
    BlockDigestGenerator =
        BlockDigestGeneratorFactory->CreateBlockDigestGenerator(*Config);

    // Restart boostrapping partitions too. Their factories already hold the
    // configuration replaced by the local patch.
    if (State->GetPartitionsState() == TPartitionInfo::READY ||
        State->GetPartitionsState() == TPartitionInfo::STARTED ||
        State->HasPartitionBootstrappers())
    {
        StopPartitions(ctx, {});
        StartPartitionsForUse(ctx);
    }

    NCloud::Reply(ctx, *args.RequestInfo, std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

void TVolumeActor::HandleChangeStorageConfig(
    const TEvVolume::TEvChangeStorageConfigRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        MakeIntrusive<TCallContext>());

    const auto* msg = ev->Get();
    ExecuteTx(ctx, CreateTx<TChangeStorageConfig>(
        requestInfo,
        msg->Record.GetStorageConfig(),
        msg->Record.GetMergeWithStorageConfigFromVolumeDB()));
}

}   // namespace NCloud::NBlockStore::NStorage
