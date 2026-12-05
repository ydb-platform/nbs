#pragma once

#include <cloud/filestore/libs/rdma/client.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/api/tablet_proxy.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/actorsystem.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/actors/util/rope.h>

#include <memory>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

template <typename TMethod>
struct TRdmaTabletRequestContext final
    : public NCloud::NStorage::NRdma::TNullContext
{
    NActors::TActorSystem* const ActorSystem;
    const NActors::TActorId Sender;
    const ui64 Cookie;
    std::unique_ptr<typename TMethod::TRequest> Request;

    TRdmaTabletRequestContext(
            NActors::TActorSystem* actorSystem,
            const NActors::TActorId& sender,
            ui64 cookie,
            std::unique_ptr<typename TMethod::TRequest> request)
        : ActorSystem(actorSystem)
        , Sender(sender)
        , Cookie(cookie)
        , Request(std::move(request))
    {}
};

////////////////////////////////////////////////////////////////////////////////

// Replaces the payload of the request with a copy that the request owns.
template <typename TRequest>
void OwnRequestPayload(TRequest& request)
{
    if (!request.GetPayloadCount()) {
        return;
    }

    const TRope& payload = request.GetPayload(0);
    TRcBuf data = TRcBuf::Uninitialized(payload.GetSize());
    TRopeUtils::Memcpy(
        data.UnsafeGetDataMut(),
        payload.Begin(),
        payload.GetSize());

    request.StripPayload();
    request.AddPayload(TRope(std::move(data)));
}

////////////////////////////////////////////////////////////////////////////////

// Handles the responses to the requests of the method. Has no state, so one
// handler serves all the requests of the method.
template <typename TMethod>
class TRdmaTabletRequestHandler final
    : public NCloud::NStorage::NRdma::IClientRequestHandler
{
    using TContext = TRdmaTabletRequestContext<TMethod>;
    using TResponse = typename TMethod::TResponse;

public:
    void HandleResponse(
        NCloud::NStorage::NRdma::TClientRequestPtr req,
        ui32 status,
        size_t responseBytes) override
    {
        auto& context = static_cast<TContext&>(*req->Context);

        auto response = std::make_unique<TResponse>();

        auto [methodId, error] = ParseRdmaTabletResponse(
            *req,
            status,
            responseBytes,
            &response->Record);

        if (!HasError(error) && methodId != TResponse::EventType) {
            error = MakeError(
                E_INVALID_STATE,
                TStringBuilder() << "unexpected response " << methodId);
        }

        if (!HasError(error)) {
            Reply(context, std::move(response));
            return;
        }

        if (error.GetCode() == E_FS_THROTTLED) {
            Reply(context, std::make_unique<TResponse>(error));
            return;
        }

        LOG_WARN_S(*context.ActorSystem, TFileStoreComponents::RDMA,
            TMethod::Name << " request failed over RDMA, sending it"
            << " through the tablet proxy: " << FormatError(error));

        OwnRequestPayload(*context.Request);

        context.ActorSystem->Send(new NActors::IEventHandle(
            MakeIndexTabletProxyServiceId(),
            context.Sender,
            context.Request.release(),
            0 /* flags */,
            context.Cookie));
    }

private:
    static void Reply(TContext& context, std::unique_ptr<TResponse> response)
    {
        context.ActorSystem->Send(new NActors::IEventHandle(
            context.Sender,
            NActors::TActorId(),
            response.release(),
            0 /* flags */,
            context.Cookie));
    }
};

template <typename TMethod>
NCloud::NStorage::NRdma::IClientRequestHandlerPtr GetRdmaTabletRequestHandler()
{
    static const NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler =
        std::make_shared<TRdmaTabletRequestHandler<TMethod>>();
    return handler;
}

////////////////////////////////////////////////////////////////////////////////

// Sends the request to the tablet through the RDMA endpoint that
// IndexTabletProxy has for the tablet's filesystem. The sender gets the
// response as it gets one from IndexTabletProxy.
//
// The payload of the request may reference memory that stays valid until the
// sender gets the response. A request that does not go over RDMA gets a
// payload of its own.
//
// Returns false if the request is not sent.
template <typename TMethod>
bool SendRdmaTabletRequest(
    const NActors::TActorContext& ctx,
    NCloud::NStorage::NRdma::IClientEndpoint& endpoint,
    std::unique_ptr<typename TMethod::TRequest>& request,
    const NActors::TActorId& sender,
    ui64 cookie,
    size_t maxResponseBytes)
{
    static const TRope NoPayload;

    auto [clientRequest, error] = AllocateRdmaTabletRequest(
        endpoint,
        GetRdmaTabletRequestHandler<TMethod>(),
        TMethod::TRequest::EventType,
        request->Record,
        request->GetPayloadCount() ? request->GetPayload(0) : NoPayload,
        maxResponseBytes);

    if (HasError(error)) {
        LOG_DEBUG(ctx, TFileStoreComponents::RDMA,
            "%s request is not sent over RDMA: %s",
            TMethod::Name,
            FormatError(error).c_str());
        OwnRequestPayload(*request);
        return false;
    }

    auto callContext = request->CallContext;
    clientRequest->Context =
        std::make_unique<TRdmaTabletRequestContext<TMethod>>(
            ctx.ActorSystem(),
            sender,
            cookie,
            std::move(request));

    endpoint.SendRequest(std::move(clientRequest), std::move(callContext));
    return true;
}

// Sends the request of an actor to the tablet: through the RDMA endpoint, if
// possbile and tablet proxy otherwise.
template <typename TMethod>
void SendTabletRequest(
    const NActors::TActorContext& ctx,
    const NCloud::NStorage::NRdma::IClientEndpointPtr& rdmaEndpoint,
    bool skipRdma,
    std::unique_ptr<typename TMethod::TRequest> request,
    ui64 cookie,
    size_t maxRdmaResponseBytes)
{
    const bool sent =
        !skipRdma &&
        rdmaEndpoint &&
        SendRdmaTabletRequest<TMethod>(
            ctx,
            *rdmaEndpoint,
            request,
            ctx.SelfID,
            cookie,
            maxRdmaResponseBytes);

    if (!sent) {
        ctx.Send(
            MakeIndexTabletProxyServiceId(),
            request.release(),
            0 /* flags */,
            cookie);
    }
}

}   // namespace NCloud::NFileStore::NStorage
