#include "service_actor.h"

#include "helpers.h"

#include <cloud/filestore/libs/storage/api/ss_proxy.h>
#include <cloud/filestore/libs/storage/api/tablet.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>
#include <cloud/filestore/libs/storage/disk_registry_proxy/api/service.h>
#include <cloud/filestore/private/api/protos/fastshard.pb.h>

#include <cloud/storage/core/libs/actors/helpers.h>

#include <google/protobuf/util/json_util.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

namespace {

////////////////////////////////////////////////////////////////////////////////
// Releases the devices that a failed create or destroy left in disk registry.
// The devices of a fast shard that still exists are kept.

class TDeallocateFastShardDevicesActionActor final
    : public TActorBootstrapped<TDeallocateFastShardDevicesActionActor>
{
private:
    const TRequestInfoPtr RequestInfo;
    const TString Input;

    NProtoPrivate::TDeallocateFastShardDevicesRequest Request;

public:
    TDeallocateFastShardDevicesActionActor(
        TRequestInfoPtr requestInfo,
        TString input);

    void Bootstrap(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void DescribeFileStore(const TActorContext& ctx);
    void GetFileSystemTopology(const TActorContext& ctx);
    void MarkForCleanup(const TActorContext& ctx);
    void DeallocateDevices(const TActorContext& ctx);

    void HandleDescribeFileStoreResponse(
        const TEvSSProxy::TEvDescribeFileStoreResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleGetFileSystemTopologyResponse(
        const TEvIndexTablet::TEvGetFileSystemTopologyResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleMarkForCleanupResponse(
        const TEvDiskRegistryProxy::TEvMarkForCleanupResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleDeallocateDevicesResponse(
        const TEvDiskRegistryProxy::TEvDeallocateDevicesResponse::TPtr& ev,
        const TActorContext& ctx);

    void ReplyAndDie(const TActorContext& ctx, const NProto::TError& error);
};

////////////////////////////////////////////////////////////////////////////////

TDeallocateFastShardDevicesActionActor::TDeallocateFastShardDevicesActionActor(
        TRequestInfoPtr requestInfo,
        TString input)
    : RequestInfo(std::move(requestInfo))
    , Input(std::move(input))
{}

void TDeallocateFastShardDevicesActionActor::Bootstrap(
    const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    if (!google::protobuf::util::JsonStringToMessage(Input, &Request).ok()) {
        ReplyAndDie(ctx, MakeError(E_ARGUMENT, "Failed to parse input"));
        return;
    }

    if (!Request.GetFileSystemId() || !Request.GetTabletId()) {
        ReplyAndDie(
            ctx,
            MakeError(E_ARGUMENT, "FileSystemId and TabletId are required"));
        return;
    }

    DescribeFileStore(ctx);
}

void TDeallocateFastShardDevicesActionActor::DescribeFileStore(
    const TActorContext& ctx)
{
    auto request = std::make_unique<TEvSSProxy::TEvDescribeFileStoreRequest>(
        Request.GetFileSystemId());
    NCloud::Send(ctx, MakeSSProxyServiceId(), std::move(request));
}

void TDeallocateFastShardDevicesActionActor::HandleDescribeFileStoreResponse(
    const TEvSSProxy::TEvDescribeFileStoreResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (msg->GetStatus() == E_NOT_FOUND) {
        MarkForCleanup(ctx);
        return;
    }

    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    // A filesystem that was created again has another tablet.
    const ui64 tabletId = msg->PathDescription.GetFileStoreDescription()
        .GetIndexTabletId();
    if (tabletId != Request.GetTabletId()) {
        MarkForCleanup(ctx);
        return;
    }

    GetFileSystemTopology(ctx);
}

void TDeallocateFastShardDevicesActionActor::GetFileSystemTopology(
    const TActorContext& ctx)
{
    auto request =
        std::make_unique<TEvIndexTablet::TEvGetFileSystemTopologyRequest>();
    request->Record.SetFileSystemId(Request.GetFileSystemId());

    NCloud::Send(ctx, MakeIndexTabletProxyServiceId(), std::move(request));
}

void TDeallocateFastShardDevicesActionActor::HandleGetFileSystemTopologyResponse(
    const TEvIndexTablet::TEvGetFileSystemTopologyResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    // The topology of a shard lists the shard and its siblings.
    const auto topology = GetShardTopology(msg->Record);
    for (const auto& shard: topology.GetShards()) {
        if (shard.GetShardId() == Request.GetFileSystemId() &&
            shard.GetType() == NProtoPrivate::TShardTopology::E_FASTSHARD)
        {
            ReplyAndDie(
                ctx,
                MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << Request.GetFileSystemId().Quote()
                        << " is a fast shard, destroy it instead"));
            return;
        }
    }

    MarkForCleanup(ctx);
}

void TDeallocateFastShardDevicesActionActor::MarkForCleanup(
    const TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Marking the devices of tablet %lu for cleanup",
        Request.GetFileSystemId().c_str(),
        Request.GetTabletId());

    auto request =
        std::make_unique<TEvDiskRegistryProxy::TEvMarkForCleanupRequest>(
            Request.GetFileSystemId(),
            Request.GetTabletId());
    NCloud::Send(ctx, MakeFileStoreDiskRegistryProxyId(), std::move(request));
}

void TDeallocateFastShardDevicesActionActor::HandleMarkForCleanupResponse(
    const TEvDiskRegistryProxy::TEvMarkForCleanupResponse::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (HasError(msg->GetError())) {
        ReplyAndDie(ctx, msg->GetError());
        return;
    }

    DeallocateDevices(ctx);
}

void TDeallocateFastShardDevicesActionActor::DeallocateDevices(
    const TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        TFileStoreComponents::SERVICE,
        "[%s] Deallocating the devices of tablet %lu",
        Request.GetFileSystemId().c_str(),
        Request.GetTabletId());

    auto request =
        std::make_unique<TEvDiskRegistryProxy::TEvDeallocateDevicesRequest>(
            Request.GetFileSystemId(),
            Request.GetTabletId());
    NCloud::Send(ctx, MakeFileStoreDiskRegistryProxyId(), std::move(request));
}

void TDeallocateFastShardDevicesActionActor::HandleDeallocateDevicesResponse(
    const TEvDiskRegistryProxy::TEvDeallocateDevicesResponse::TPtr& ev,
    const TActorContext& ctx)
{
    ReplyAndDie(ctx, ev->Get()->GetError());
}

void TDeallocateFastShardDevicesActionActor::ReplyAndDie(
    const TActorContext& ctx,
    const NProto::TError& error)
{
    if (HasError(error)) {
        LOG_ERROR(
            ctx,
            TFileStoreComponents::SERVICE,
            "[%s] Deallocating the devices of tablet %lu failed: %s",
            Request.GetFileSystemId().c_str(),
            Request.GetTabletId(),
            FormatError(error).c_str());
    }

    auto response =
        std::make_unique<TEvService::TEvExecuteActionResponse>(error);
    if (!HasError(error)) {
        google::protobuf::util::MessageToJsonString(
            NProtoPrivate::TDeallocateFastShardDevicesResponse(),
            response->Record.MutableOutput());
    }

    NCloud::Reply(ctx, *RequestInfo, std::move(response));
    Die(ctx);
}

STFUNC(TDeallocateFastShardDevicesActionActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvSSProxy::TEvDescribeFileStoreResponse,
            HandleDescribeFileStoreResponse);
        HFunc(
            TEvIndexTablet::TEvGetFileSystemTopologyResponse,
            HandleGetFileSystemTopologyResponse);
        HFunc(
            TEvDiskRegistryProxy::TEvMarkForCleanupResponse,
            HandleMarkForCleanupResponse);
        HFunc(
            TEvDiskRegistryProxy::TEvDeallocateDevicesResponse,
            HandleDeallocateDevicesResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TFileStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr TStorageServiceActor::CreateDeallocateFastShardDevicesActionActor(
    TRequestInfoPtr requestInfo,
    TString input)
{
    return std::make_unique<TDeallocateFastShardDevicesActionActor>(
        std::move(requestInfo),
        std::move(input));
}

}   // namespace NCloud::NFileStore::NStorage
