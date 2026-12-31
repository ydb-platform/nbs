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

class TReadBlocksRemoteRequestActor final
    : public TActorBootstrapped<TReadBlocksRemoteRequestActor>
{
private:
    const TEvService::TEvReadBlocksLocalRequest::TPtr Request;
    const TVolumePipeRequest PipeRequest;

public:
    TReadBlocksRemoteRequestActor(
            TEvService::TEvReadBlocksLocalRequest::TPtr request,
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

        LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
            "Converted Local to gRPC ReadBlocks request for client %s to volume %s",
            clientId.Quote().data(),
            diskId.Quote().data());

        PipeRequest.Send(ctx, std::move(request));
    }

    std::unique_ptr<TEvService::TEvReadBlocksRequest> CreateRemoteRequest()
    {
        const auto* msg = Request->Get();

        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>(
            msg->CallContext,
            msg->Record);

        // TODO: CommitId
        return request;
    }

private:
    STFUNC(StateWait)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvService::TEvReadBlocksResponse, HandleReadBlocksResponse);

            default:
                HandleUnexpectedEvent(
                    ev,
                    TBlockStoreComponents::SERVICE,
                    __PRETTY_FUNCTION__);
                break;
        }
    }

    void HandleReadBlocksResponse(
        const TEvService::TEvReadBlocksResponse::TPtr& ev,
        const TActorContext& ctx)
    {
        auto* msg = ev->Get();

        if (SUCCEEDED(msg->GetStatus())) {
            const auto blockSize = Request->Get()->Record.GetBlockSize();
            auto sgListOrError = GetSgList(msg->Record, blockSize);

            if (HasError(sgListOrError)) {
                *msg->Record.MutableError() = sgListOrError.GetError();
            } else if (auto guard = Request->Get()->Record.Sglist.Acquire()) {
                const auto& src = sgListOrError.GetResult();
                size_t bytesCopied = SgListCopy(src, guard.Get());
                Y_ABORT_UNLESS(
                    bytesCopied ==
                    Request->Get()->Record.GetBlocksCount() * blockSize);
            } else {
                *msg->Record.MutableError() =
                    MakeError(E_REJECTED, "failed to fill output buffer");
            }
        }

        LOG_TRACE(ctx, TBlockStoreComponents::SERVICE,
            "Converted ReadBlocks response using gRPC IPC to Local IPC");

        msg->Record.ClearBlocks();
        auto response = std::make_unique<TEvService::TEvReadBlocksLocalResponse>(
            NProto::TReadBlocksLocalResponse(std::move(msg->Record)));

        NCloud::Reply(ctx, *Request, std::move(response));

        Die(ctx);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateReadBlocksRemoteActor(
    TEvService::TEvReadBlocksLocalRequest::TPtr request,
    TVolumePipeRequest pipeRequest)
{
    return std::make_unique<TReadBlocksRemoteRequestActor>(
        std::move(request),
        pipeRequest);
}

}   // namespace NCloud::NBlockStore::NStorage
