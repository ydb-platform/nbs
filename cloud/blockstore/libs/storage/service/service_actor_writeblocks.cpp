#include "service_actor.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/common/iovector.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/undelivered.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/api/volume_proxy.h>
#include <cloud/blockstore/libs/storage/core/block_handler.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

#include <util/string/builder.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

class TWriteBlocksRemoteRequestActor final
    : public TActorBootstrapped<TWriteBlocksRemoteRequestActor>
{
private:
    const TEvService::TEvWriteBlocksLocalRequest::TPtr Request;
    const ui64 BlockSize;
    const TActorId VolumeClient;

public:
    TWriteBlocksRemoteRequestActor(
            TEvService::TEvWriteBlocksLocalRequest::TPtr request,
            ui64 blockSize,
            TActorId volumeClient)
        : Request(request)
        , BlockSize(blockSize)
        , VolumeClient(volumeClient)
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        ConvertToRemoteAndSend(ctx);
        Become(&TThis::StateWait);
    }

private:
    void ConvertToRemoteAndSend(const TActorContext& ctx)
    {
        const auto* msg = Request->Get();
        const auto& clientId = GetClientId(*msg);
        const auto& diskId = GetDiskId(*msg);

        auto [request, error] = CreateRemoteRequest();
        if (HasError(error)) {
            ReplyAndDie(ctx, error);
            return;
        }

        LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
            "Converted Local to gRPC WriteBlocks request for client %s to volume %s",
            clientId.Quote().data(),
            diskId.Quote().data());

        auto undeliveredActor = SelfId();

        auto event = std::make_unique<IEventHandle>(
            VolumeClient,
            SelfId(),
            request.release(),
            Request->Flags | IEventHandle::FlagForwardOnNondelivery,  // flags
            Request->Cookie,  // cookie
            &undeliveredActor    // forwardOnNondelivery
        );
        ctx.Send(event.release());
    }

    TResultOrError<std::unique_ptr<TEvService::TEvWriteBlocksRequest>>
    CreateRemoteRequest()
    {
        const auto* msg = Request->Get();
        const auto& local = msg->Record;
        const bool isCellCopy = !local.GetHeaders().GetCopyLinkUUID().empty();
        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>(
            msg->CallContext);
        auto allocateBuffers = [&]
        {
            return ResizeIOVector(
                *request->Record.MutableBlocks(),
                local.BlocksCount,
                BlockSize);
        };

        // Preserve the short SG guard lifetime for ordinary mounted writes.
        TSgList dst;
        if (!isCellCopy) {
            request->Record = local;
            dst = allocateBuffers();
        }
        auto guard = local.Sglist.Acquire();
        if (!guard) {
            if (isCellCopy) {
                return MakeError(E_CANCELLED, "Cell copy buffer is closed");
            }
            return MakeError(E_REJECTED, "failed to create remote request");
        }

        // Without a mount the size comes from the sender. Validate the same
        // buffers we are about to serialize before allocating the destination.
        const ui64 bytes = local.BlocksCount * BlockSize;
        if (isCellCopy) {
            const auto bufferSize = SgListGetSize(guard.Get());
            if (!bytes || bytes > Max<ui32>() || bytes != bufferSize) {
                return MakeError(
                    E_ARGUMENT,
                    TStringBuilder()
                        << "Invalid copy buffer for disk "
                        << local.GetDiskId().Quote() << ": " << bufferSize
                        << " bytes for " << local.BlocksCount << " blocks of "
                        << BlockSize << " bytes");
            }
            NProto::CopyWriteRequestMetadata(local, request->Record);
            dst = allocateBuffers();
        }

        const size_t bytesWritten = SgListCopy(guard.Get(), dst);
        Y_ABORT_UNLESS(bytesWritten == bytes);
        return request;
    }

    void ReplyAndDie(const TActorContext& ctx, const NProto::TError& error)
    {
        auto response = std::make_unique<TEvService::TEvWriteBlocksLocalResponse>(error);

        NCloud::Reply(ctx, *Request, std::move(response));

        Die(ctx);
    }

private:
    STFUNC(StateWait)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvService::TEvWriteBlocksResponse, HandleWriteBlocksResponse);

            HFunc(TEvService::TEvWriteBlocksRequest, HandleUndelivery);

            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
                break;
        }
    }

    void HandleUndelivery(
        const TEvService::TEvWriteBlocksRequest::TPtr&,
        const TActorContext& ctx)
    {
        ReplyAndDie(ctx, MakeTabletIsDeadError(E_REJECTED, __LOCATION__));
    }

    void HandleWriteBlocksResponse(
        const TEvService::TEvWriteBlocksResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto* msg = ev->Get();

        auto response = std::make_unique<TEvService::TEvWriteBlocksLocalResponse>(
            msg->Record);

        NCloud::Reply(ctx, *Request, std::move(response));

        Die(ctx);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateWriteBlocksRemoteActor(
    TEvService::TEvWriteBlocksLocalRequest::TPtr request,
    ui64 blockSize,
    TActorId volumeClient)
{
    return std::make_unique<TWriteBlocksRemoteRequestActor>(
        std::move(request),
        blockSize,
        volumeClient);
}

}   // namespace NCloud::NBlockStore::NStorage
