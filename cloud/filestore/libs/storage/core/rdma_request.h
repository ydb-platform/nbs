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

    // The request is sent again with a larger buffer if its response does not
    // fit the buffer.
    const NCloud::NStorage::NRdma::IClientEndpointPtr Endpoint;
    std::unique_ptr<typename TMethod::TRequest> Request;
    const size_t MaxResponseBytes;

    TRdmaTabletRequestContext(
            NActors::TActorSystem* actorSystem,
            const NActors::TActorId& sender,
            ui64 cookie,
            NCloud::NStorage::NRdma::IClientEndpointPtr endpoint,
            std::unique_ptr<typename TMethod::TRequest> request,
            size_t maxResponseBytes)
        : ActorSystem(actorSystem)
        , Sender(sender)
        , Cookie(cookie)
        , Endpoint(std::move(endpoint))
        , Request(std::move(request))
        , MaxResponseBytes(maxResponseBytes)
    {}
};

////////////////////////////////////////////////////////////////////////////////

// Replaces the payload of the request, which may reference the memory of
// iovecs, with a deep copy that the request owns.
template <typename TRequest>
void DeepCopyIovecsToPayload(TRequest& request)
{
    if (!request.GetPayloadCount()) {
        return;
    }

    const TRope& payload = request.GetPayload(0);
    const auto bytesToCopy = payload.GetSize();
    // only 1 allocation
    TRcBuf buffer = TRcBuf::Uninitialized(bytesToCopy);
    TRopeUtils::Memcpy(buffer.UnsafeGetDataMut(), payload.Begin(), bytesToCopy);

    request.StripPayload();
    request.AddPayload(TRope(std::move(buffer)));
}

////////////////////////////////////////////////////////////////////////////////

// Handles the responses to the requests of the method. Has no state, so one
// handler serves all the requests of the method.
//
// A request whose response did not fit the buffer is sent again
// with a buffer twice as large, the largest buffer of the endpoint at most. If
// the response does not fit the largest buffer, the endpoint is stopped: the
// requests go through IndexTabletProxy until it starts a new endpoint.
//
// The sender gets the response of the tablet or one of the errors:
// E_FS_THROTTLED - the RDMA server has throttled the request;
// E_REJECTED - any other failure of the request. It comes as the one that
// IndexTabletProxy sends when the pipe breaks: from the id of the proxy.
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

        if (!HasError(error) || error.GetCode() == E_FS_THROTTLED) {
            if (HasError(error)) {
                response = std::make_unique<TResponse>(error);
            }
            Reply(context, NActors::TActorId(), std::move(response));
            return;
        }

        Y_ABORT_UNLESS(
            error.GetCode() != E_NOT_IMPLEMENTED,
            "%s request is not supported over RDMA: %s",
            TMethod::Name,
            FormatError(error).c_str());

        if (error.GetCode() == E_RDMA_RESPONSE_TOO_LARGE) {
            const size_t largest =
                GetMaxRdmaTabletResponseBytes(*context.Endpoint);

            if (context.MaxResponseBytes < largest) {
                if (SendWithLargerBuffer(*req, largest)) {
                    return;
                }
            } else {
                LOG_ERROR_S(*context.ActorSystem, TFileStoreComponents::RDMA,
                    TMethod::Name << " response did not fit "
                    << context.MaxResponseBytes << " bytes, the largest RDMA"
                    << " buffer: stopping the RDMA endpoint");

                context.Endpoint->Stop();
            }
        }

        LOG_WARN_S(*context.ActorSystem, TFileStoreComponents::RDMA,
            TMethod::Name << " request failed over RDMA: "
            << FormatError(error));

        // We need MakeIndexTabletProxyServiceId here, because for
        // ConfirmAddData and CancelAddData we have special cases where we need
        // to distinguish tablet errors from transport and currently it
        // identifies transport error by the MakeIndexTabletProxyServiceId
        Reply(
            context,
            MakeIndexTabletProxyServiceId(),
            std::make_unique<TResponse>(MakeError(
                E_REJECTED,
                TStringBuilder()
                    << "request failed over RDMA: " << FormatError(error))));
    }

private:
    // Sends the request again with a response buffer twice as large
    static bool SendWithLargerBuffer(
        NCloud::NStorage::NRdma::TClientRequest& req,
        size_t largest)
    {
        auto& context = static_cast<TContext&>(*req.Context);

        // double the real used(aligned) buffer size
        const size_t maxResponseBytes =
            Min(2 * req.ResponseBuffer.size(), largest);

        if (!SendRdmaTabletRequest<TMethod>(
                context.ActorSystem,
                context.Endpoint,
                context.Request,
                context.Sender,
                context.Cookie,
                maxResponseBytes))
        {
            return false;
        }

        LOG_WARN_S(*context.ActorSystem, TFileStoreComponents::RDMA,
            TMethod::Name << " response did not fit "
            << context.MaxResponseBytes << " bytes, sending the request again"
            << " with " << maxResponseBytes << " bytes");
        return true;
    }

    static void Reply(
        TContext& context,
        const NActors::TActorId& sender,
        std::unique_ptr<TResponse> response)
    {
        context.ActorSystem->Send(new NActors::IEventHandle(
            context.Sender,
            sender,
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
// response as it gets one from IndexTabletProxy, see
// "TRdmaTabletRequestHandler" for the errors.
//
// The payload of the request may reference memory that stays valid until the
// sender gets the response.
//
// Returns false if the request is not sent.
template <typename TMethod>
bool SendRdmaTabletRequest(
    NActors::TActorSystem* actorSystem,
    const NCloud::NStorage::NRdma::IClientEndpointPtr& endpoint,
    std::unique_ptr<typename TMethod::TRequest>& request,
    const NActors::TActorId& sender,
    ui64 cookie,
    size_t maxResponseBytes)
{
    static const TRope NoPayload;

    auto [clientRequest, error] = AllocateRdmaTabletRequest(
        *endpoint,
        GetRdmaTabletRequestHandler<TMethod>(),
        TMethod::TRequest::EventType,
        request->Record,
        request->GetPayloadCount() ? request->GetPayload(0) : NoPayload,
        maxResponseBytes);

    if (HasError(error)) {
        LOG_DEBUG_S(*actorSystem, TFileStoreComponents::RDMA,
            TMethod::Name << " request is not sent over RDMA: "
            << FormatError(error));
        return false;
    }

    auto callContext = request->CallContext;
    clientRequest->Context =
        std::make_unique<TRdmaTabletRequestContext<TMethod>>(
            actorSystem,
            sender,
            cookie,
            endpoint,
            std::move(request),
            maxResponseBytes);

    endpoint->SendRequest(std::move(clientRequest), std::move(callContext));
    return true;
}

// Sends the request of an actor to the tablet: through the RDMA endpoint, if
// possbile and tablet proxy otherwise. A request that the RDMA endpoint does
// not take gets a payload of its own.
template <typename TMethod>
void SendTabletRequest(
    const NActors::TActorContext& ctx,
    const NCloud::NStorage::NRdma::IClientEndpointPtr& rdmaEndpoint,
    bool skipRdma,
    std::unique_ptr<typename TMethod::TRequest> request,
    ui64 cookie,
    size_t maxRdmaResponseBytes)
{
    const bool useRdma = !skipRdma && rdmaEndpoint;
    const bool sent = useRdma &&
                      SendRdmaTabletRequest<TMethod>(
                          ctx.ActorSystem(),
                          rdmaEndpoint,
                          request,
                          ctx.SelfID,
                          cookie,
                          Min(maxRdmaResponseBytes,
                              GetMaxRdmaTabletResponseBytes(*rdmaEndpoint)));

    if (!sent) {
        if (useRdma) {
            DeepCopyIovecsToPayload(*request);
        }

        ctx.Send(
            MakeIndexTabletProxyServiceId(),
            request.release(),
            0 /* flags */,
            cookie);
    }
}

}   // namespace NCloud::NFileStore::NStorage
