#include "rdma_server_handler.h"

#include "rdma_private.h"

#include <cloud/filestore/libs/diagnostics/critical_events.h>
#include <cloud/filestore/libs/rdma/transport.h>
#include <cloud/filestore/libs/storage/api/components.h>
#include <cloud/filestore/libs/storage/api/service.h>
#include <cloud/filestore/libs/storage/api/tablet.h>

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/kikimr/actorsystem.h>

#include <contrib/ydb/library/actors/core/event.h>

#include <util/generic/ylimits.h>
#include <util/string/builder.h>

#include <atomic>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

// The sender of the request is the forwarder, which serves every vhost of a
// node and must not become the client of the pipe: the filesystem events go
// to the client that has registered the pipe.
template <typename T>
void DisableFileSystemEventClientRegistration(T& record)
{
    if constexpr (requires { record.MutableHeaders(); }) {
        record.MutableHeaders()
            ->SetFileSystemEventClientRegistrationDisabled(true);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TActorSystemRdmaRequestHandler final
    : public IRdmaTabletRequestHandler
{
private:
    const IActorSystemPtr ActorSystem;
    const TRdmaTabletPipePtr Pipe;
    const ui32 ConnectionId;
    TLog Log;

    std::atomic<ui32> LastRequestId = 0;

public:
    TActorSystemRdmaRequestHandler(
            IActorSystemPtr actorSystem,
            TRdmaTabletPipePtr pipe,
            ui32 connectionId,
            TLog log)
        : ActorSystem(std::move(actorSystem))
        , Pipe(std::move(pipe))
        , ConnectionId(connectionId)
        , Log(std::move(log))
    {}

    TFuture<TTabletTransportResponse> HandleRequest(
        const NProtoPrivate::TTabletRdmaRequest& envelope,
        TStringBuf requestBody,
        TRope payload,
        TCallContextBasePtr callContext) override
    {
        Y_UNUSED(callContext);

        const ui32 methodId = envelope.GetMethodId();

        if (!IsRdmaTabletMethod(methodId)) {
            return MakeFuture(Reject(
                E_NOT_IMPLEMENTED,
                TStringBuilder()
                    << "method is not supported over RDMA: " << methodId));
        }

        if (Pipe->Gone) {
            return MakeFuture(Reject(
                E_REJECTED,
                TStringBuilder() << "pipe server is gone: "
                                 << Pipe->PipeServerId.ToString()));
        }

        auto promise = NewPromise<TTabletTransportResponse>();

        switch (methodId) {

#define FILESTORE_RDMA_FORWARD_CASE(name, ns)                                  \
    case ns::TEv##name##Request::EventType: {                                  \
        using TMethod = ns::T##name##Method;                                   \
        auto request = std::make_unique<typename TMethod::TRequest>();         \
        if (!request->Record.ParseFromArray(                                   \
                requestBody.data(),                                            \
                requestBody.size()))                                           \
        {                                                                      \
            const TString message = TStringBuilder()                           \
                << "malformed RDMA request body for method " << methodId;      \
            ReportTabletRdmaCritEvent(message);                                \
            promise.SetValue(Reject(E_ARGUMENT, message));                     \
            break;                                                             \
        }                                                                      \
        DisableFileSystemEventClientRegistration(request->Record);             \
        if (payload) {                                                         \
            request->AddPayload(std::move(payload));                           \
        }                                                                      \
        Send(std::move(request), promise);                                     \
        break;                                                                 \
    }                                                                          \
// FILESTORE_RDMA_FORWARD_CASE

            FILESTORE_RDMA_REQUESTS(FILESTORE_RDMA_FORWARD_CASE)

#undef FILESTORE_RDMA_FORWARD_CASE

            default: {
                const TString message = TStringBuilder()
                    << "unexpected RDMA method " << methodId;
                ReportTabletRdmaCritEvent(message);
                promise.SetValue(Reject(E_NOT_IMPLEMENTED, message));
                break;
            }
        }

        return promise.GetFuture();
    }

private:
    TTabletTransportResponse Reject(ui32 code, TString message)
    {
        STORAGE_WARN("Reject RDMA request: " << message);
        return TTabletTransportResponse(MakeError(code, std::move(message)));
    }

    void Send(
        std::unique_ptr<IEventBase> request,
        TPromise<TTabletTransportResponse> promise)
    {
        // The forwarder of the tablet tracks the requests of all the tablet's
        // connections by cookie.
        // "LastRequestId" is expected to overflow: a full circle of 2^32
        // requests takes more than an hour, and no request stays in flight
        // that long.
        const ui64 cookie =
            MakeRdmaRequestCookie(ConnectionId, ++LastRequestId);

        // The forwarder must know the cookie before the tablet can answer.
        const bool tracked = ActorSystem->Send(std::make_unique<IEventHandle>(
            Pipe->ForwarderId,
            TActorId(),
            new TEvRdmaTabletPrivate::TEvTrackRequest(
                Pipe->TabletActorId,
                cookie,
                std::move(promise)),
            0,   // flags
            cookie));

        if (!tracked) {
            // the dropped event has rejected the request
            STORAGE_WARN(
                "RDMA request " << GetRdmaRequestId(cookie) << " of connection "
                << ConnectionId << " is rejected: the forwarder of tablet "
                << Pipe->TabletActorId << " has stopped");
            return;
        }

        // Addressed to the client's pipe server and rewritten to the tablet,
        // the request reaches the tablet as one received through that pipe.
        auto ev = std::make_unique<IEventHandle>(
            Pipe->PipeServerId,
            Pipe->ForwarderId,
            request.release(),
            IEventHandle::FlagTrackDelivery,
            cookie);
        ev->Rewrite(ev->GetTypeRewrite(), Pipe->TabletActorId);
        ActorSystem->Send(std::move(ev));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TActorSystemRdmaEndpointHandler final
    : public IRdmaTabletEndpointHandler
{
private:
    const IActorSystemPtr ActorSystem;
    const TRdmaTabletRegistryPtr Registry;
    const TLog Log;

    std::atomic<ui64> LastConnectionId = 0;

public:
    TActorSystemRdmaEndpointHandler(
            IActorSystemPtr actorSystem,
            TRdmaTabletRegistryPtr registry)
        : ActorSystem(std::move(actorSystem))
        , Registry(std::move(registry))
        , Log(ActorSystem->CreateLog(
              GetComponentName(TFileStoreComponents::RDMA)))
    {}

    TResultOrError<IRdmaTabletRequestHandlerPtr> HandleConnect(
        const TActorId& pipeServerId) override
    {
        auto pipe = Registry->FindPipe(pipeServerId);
        if (!pipe) {
            return MakeError(
                E_REJECTED,
                TStringBuilder()
                    << "unknown pipe server: " << pipeServerId.ToString());
        }

        const ui64 connectionId = ++LastConnectionId;
        Y_ABORT_UNLESS(
            connectionId <= Max<ui32>(),
            "RDMA connection ids are exhausted");

        return IRdmaTabletRequestHandlerPtr(
            std::make_shared<TActorSystemRdmaRequestHandler>(
                ActorSystem,
                std::move(pipe),
                static_cast<ui32>(connectionId),
                Log));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsRdmaTabletMethod(ui32 methodId)
{
    switch (methodId) {

#define FILESTORE_RDMA_METHOD_CASE(name, ns)                                   \
    case ns::TEv##name##Request::EventType:                                    \
// FILESTORE_RDMA_METHOD_CASE

        FILESTORE_RDMA_REQUESTS(FILESTORE_RDMA_METHOD_CASE)

#undef FILESTORE_RDMA_METHOD_CASE

            return true;

        default:
            return false;
    }
}

IRdmaTabletEndpointHandlerPtr CreateActorSystemRdmaEndpointHandler(
    IActorSystemPtr actorSystem,
    TRdmaTabletRegistryPtr registry)
{
    return std::make_shared<TActorSystemRdmaEndpointHandler>(
        std::move(actorSystem),
        std::move(registry));
}

}   // namespace NCloud::NFileStore::NStorage
