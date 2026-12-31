#include "service_actor.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/common/iovector.h>
#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/storage/api/volume.h>
#include <cloud/blockstore/libs/storage/core/block_handler.h>
#include <cloud/blockstore/libs/storage/core/probes.h>
#include <cloud/blockstore/libs/storage/core/proto_helpers.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>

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
    const TVolumePipeRequest PipeRequest;

public:
    TWriteBlocksRemoteRequestActor(
            TEvService::TEvWriteBlocksLocalRequest::TPtr request,
            TVolumePipeRequest pipeRequest)
        : Request(request)
        , PipeRequest(pipeRequest)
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

        auto request = CreateRemoteRequest();
        if (!request) {
            // Complete the registered request even if we could not send it.
            NCloud::Send(
                ctx,
                PipeRequest.VolumeClient,
                std::make_unique<TEvService::TEvWriteBlocksResponse>(
                    MakeError(E_REJECTED, "failed to create remote request")),
                PipeRequest.RequestId);
            return;
        }

        LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
            "Converted Local to gRPC WriteBlocks request for client %s to volume %s",
            clientId.Quote().data(),
            diskId.Quote().data());

        PipeRequest.Send(ctx, std::move(request));
    }

    std::unique_ptr<TEvService::TEvWriteBlocksRequest> CreateRemoteRequest()
    {
        const auto* msg = Request->Get();

        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>(
            msg->CallContext,
            msg->Record);

        const auto blockSize = msg->Record.GetBlockSize();
        auto dst = ResizeIOVector(
            *request->Record.MutableBlocks(),
            msg->Record.BlocksCount,
            blockSize);

        if (auto guard = msg->Record.Sglist.Acquire()) {
            size_t bytesWritten = SgListCopy(guard.Get(), dst);
            Y_ABORT_UNLESS(bytesWritten == msg->Record.BlocksCount * blockSize);
            return request;
        }

        return nullptr;
    }

private:
    STFUNC(StateWait)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvService::TEvWriteBlocksResponse, HandleWriteBlocksResponse);

            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
                break;
        }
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
    TVolumePipeRequest pipeRequest)
{
    return std::make_unique<TWriteBlocksRemoteRequestActor>(
        std::move(request),
        pipeRequest);
}

}   // namespace NCloud::NBlockStore::NStorage
