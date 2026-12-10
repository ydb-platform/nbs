#include "endpoint.h"

#include "protocol.h"
#include "transport.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/context.h>
#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/server.h>

#include <library/cpp/threading/future/future.h>

#include <google/protobuf/message.h>

#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

namespace {

using namespace NCloud::NStorage::NRdma;

////////////////////////////////////////////////////////////////////////////////

using TEndpointFuture = NThreading::TFuture<std::weak_ptr<IServerEndpoint>>;

////////////////////////////////////////////////////////////////////////////////

class TRequestHandler final
    : public IServerHandler
    , public std::enable_shared_from_this<TRequestHandler>
{
private:
    const IRdmaTabletRequestHandlerPtr RequestHandler;
    const TEndpointFuture Endpoint;
    TLog Log;

public:
    TRequestHandler(
            IRdmaTabletRequestHandlerPtr requestHandler,
            TEndpointFuture endpoint,
            TLog log)
        : RequestHandler(std::move(requestHandler))
        , Endpoint(std::move(endpoint))
        , Log(std::move(log))
    {}

    TCallContextBasePtr CreateCallContext() override
    {
        return MakeIntrusive<TCallContextBase>(ui64{0});
    }

    void HandleRequest(
        void* context,
        TCallContextBasePtr callContext,
        TStringBuf in,
        TStringBuf out) override
    {
        auto resultOrError = TTabletRdmaProtocol::Serializer()->Parse(in);
        if (HasError(resultOrError)) {
            const auto& error = resultOrError.GetError();
            STORAGE_WARN(
                "failed to parse RDMA request: " << FormatError(error));
            SendError(context, E_ARGUMENT, error.GetMessage());
            return;
        }

        auto parsed = resultOrError.ExtractResult();
        if (parsed.MsgId != TTabletRdmaProtocol::TabletRequest) {
            STORAGE_WARN("unexpected RDMA message id: " << parsed.MsgId);
            SendError(
                context,
                E_NOT_IMPLEMENTED,
                "unexpected RDMA message id in request");
            return;
        }

        const auto* envelope =
            static_cast<NProtoPrivate::TTabletRdmaRequest*>(parsed.Proto.get());

        const size_t payloadSize = envelope->GetPayloadSize();
        if (payloadSize > parsed.Data.size()) {
            STORAGE_WARN(
                "RDMA request payload does not fit the request: "
                << payloadSize << " payload bytes, " << parsed.Data.size()
                << " request bytes");
            SendError(
                context,
                E_ARGUMENT,
                "invalid payload size in RDMA request");
            return;
        }

        const TStringBuf requestBody =
            parsed.Data.Head(parsed.Data.size() - payloadSize);

        TRope payload;
        if (payloadSize) {
            payload = TRope(TRcBuf::Copy(
                parsed.Data.data() + requestBody.size(),
                payloadSize));
        }

        auto error = SafeExecute<NProto::TError>(
            [&]
            {
                RequestHandler
                    ->HandleRequest(
                        *envelope,
                        requestBody,
                        std::move(payload),
                        std::move(callContext))
                    .Subscribe(
                        [self = shared_from_this(), context, out](
                            const NThreading::TFuture<TTabletTransportResponse>&
                                future)
                        { self->CompleteRequest(context, out, future); });
                return NProto::TError();
            });

        if (HasError(error)) {
            STORAGE_ERROR(
                "failed to dispatch RDMA request: " << FormatError(error));
            SendError(context, error.GetCode(), error.GetMessage());
        }
    }

private:
    IServerEndpointPtr GetEndpoint() const
    {
        return Endpoint.GetValueSync().lock();
    }

    void SendResponse(void* context, size_t responseBytes) const
    {
        if (auto endpoint = GetEndpoint()) {
            endpoint->SendResponse(context, responseBytes);
        }
    }

    void SendError(void* context, ui32 error, TStringBuf message) const
    {
        if (auto endpoint = GetEndpoint()) {
            endpoint->SendError(context, error, message);
        }
    }

    void CompleteRequest(
        void* context,
        TStringBuf out,
        const NThreading::TFuture<TTabletTransportResponse>& future)
    {
        auto result = SafeExecute<TResultOrError<size_t>>(
            [&] { return SerializeResponse(out, future.GetValue()); });

        if (HasError(result)) {
            const auto& error = result.GetError();
            STORAGE_DEBUG("RDMA request failed: " << FormatError(error));
            SendError(context, error.GetCode(), error.GetMessage());
            return;
        }

        SendResponse(context, result.GetResult());
    }

    TResultOrError<size_t> SerializeResponse(
        TStringBuf out,
        const TTabletTransportResponse& response) const
    {
        if (HasError(response.Error)) {
            return response.Error;
        }

        const size_t recordLen =
            response.Response ? response.Response->ByteSizeLong() : 0;
        const size_t payloadLen = response.Payload.GetSize();
        const size_t dataLen = recordLen + payloadLen;

        NProtoPrivate::TTabletRdmaResponse envelope;
        envelope.SetMethodId(response.MethodId);
        envelope.SetPayloadSize(payloadLen);

        if (dataLen > out.size() ||
            TProtoMessageSerializer::MessageByteSize(envelope, dataLen) >
                out.size())
        {
            STORAGE_WARN(
                "RDMA response does not fit the message buffer: "
                << dataLen << " body bytes, " << out.size() << " buffer bytes");
            return MakeError(
                E_RDMA_RESPONSE_TOO_LARGE,
                "response does not fit one RDMA message");
        }

        const size_t offset = TProtoMessageSerializer::SerializeWithDataLength(
            out,
            TTabletRdmaProtocol::TabletResponse,
            0,   // flags
            envelope,
            dataLen);

        auto* body = const_cast<char*>(out.data()) + offset;

        if (response.Response) {
            auto* end = response.Response->SerializeWithCachedSizesToArray(
                reinterpret_cast<ui8*>(body));
            Y_DEBUG_ABORT_UNLESS(
                end == reinterpret_cast<ui8*>(body) + recordLen);
        }

        TRopeUtils::Memcpy(
            body + recordLen,
            response.Payload.Begin(),
            payloadLen);

        return offset + dataLen;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TEndpointHandler final
    : public IServerEndpointHandler
{
private:
    const IRdmaTabletEndpointHandlerPtr EndpointHandler;
    const TLog Log;

    NThreading::TPromise<std::weak_ptr<IServerEndpoint>> Endpoint =
        NThreading::NewPromise<std::weak_ptr<IServerEndpoint>>();

public:
    TEndpointHandler(IRdmaTabletEndpointHandlerPtr endpointHandler, TLog log)
        : EndpointHandler(std::move(endpointHandler))
        , Log(std::move(log))
    {}

    void SetEndpoint(std::weak_ptr<IServerEndpoint> endpoint)
    {
        Endpoint.SetValue(std::move(endpoint));
    }

    TResultOrError<TServerConnection> HandleConnect(
        TStringBuf externalData) override
    {
        auto [pipeServerId, parseError] =
            TTabletRdmaProtocol::ParsePipeServerId(externalData);
        if (HasError(parseError)) {
            return parseError;
        }

        auto [requestHandler, error] =
            EndpointHandler->HandleConnect(pipeServerId);
        if (HasError(error)) {
            return error;
        }

        if (!requestHandler) {
            return MakeError(E_INVALID_STATE, "no handler for the connection");
        }

        return TServerConnection{
            .RequestHandler = std::make_shared<TRequestHandler>(
                std::move(requestHandler),
                Endpoint.GetFuture(),
                Log),
            .ConnectionHandler = nullptr,
        };
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

NProto::TError StartRdmaTabletEndpoint(
    IServer& server,
    const TString& host,
    ui32 port,
    TLog log,
    IRdmaTabletEndpointHandlerPtr endpointHandler)
{
    auto handler = std::make_shared<TEndpointHandler>(
        std::move(endpointHandler),
        std::move(log));

    auto endpoint = server.StartEndpoint(host, port, handler);
    handler->SetEndpoint(endpoint);

    if (!endpoint) {
        return MakeError(
            E_FAIL,
            TStringBuilder()
                << "unable to start RDMA endpoint " << host << ":" << port);
    }

    return NProto::TError();
}

}   // namespace NCloud::NFileStore::NStorage
