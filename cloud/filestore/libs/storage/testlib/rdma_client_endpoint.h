#pragma once

#include <cloud/filestore/libs/rdma/protocol.h>
#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

struct TTestRdmaClientRequest final
    : public NCloud::NStorage::NRdma::TClientRequest
{
    TString In;
    TString Out;

    TTestRdmaClientRequest(
            NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler,
            std::unique_ptr<NCloud::NStorage::NRdma::TNullContext> context,
            size_t requestBytes,
            size_t responseBytes)
        : TClientRequest(std::move(handler), std::move(context))
        , In(requestBytes, 0)
        , Out(responseBytes, 0)
    {
        RequestBuffer = In;
        ResponseBuffer = Out;
    }
};

////////////////////////////////////////////////////////////////////////////////

// RDMA endpoint of a client that is not connected to any server: it answers
// the tablet requests itself.
struct TTestRdmaClientEndpoint
    : public NCloud::NStorage::NRdma::IClientEndpoint
{
    struct TResponse
    {
        ui32 MethodId = 0;
        TString Record;
        TString Payload;
    };

    // refuses to take a request
    bool Unavailable = false;
    bool Stopped = false;
    // fails the requests it has taken
    bool Failing = false;
    // answers as an RDMA server that throttles the requests
    bool Throttling = false;
    // answers as an RDMA server whose response does not fit a smaller buffer
    size_t MinResponseBufferSize = 0;
    // refuses to take a request with a larger response buffer
    size_t MaxResponseBufferSize = Max<size_t>();

    THashMap<ui32, TResponse> MethodIdToResponse;
    THashMap<ui32, ui32> MethodIdToRequestCount;
    THashMap<ui32, TString> MethodIdToRequestBody;
    THashMap<ui32, TString> MethodIdToRequestPayload;
    THashMap<ui32, size_t> MethodIdToResponseBufferSize;

    template <typename TMethod, typename TRecord>
    void SetResponse(const TRecord& record)
    {
        SetResponse<TMethod>(record, TString() /* payload */);
    }

    template <typename TMethod, typename TRecord>
    void SetResponse(const TRecord& record, TString payload)
    {
        MethodIdToResponse[TMethod::TRequest::EventType] = {
            .MethodId = TMethod::TResponse::EventType,
            .Record = record.SerializeAsString(),
            .Payload = std::move(payload)};
    }

    TResultOrError<NCloud::NStorage::NRdma::TClientRequestPtr> AllocateRequest(
        NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler,
        std::unique_ptr<NCloud::NStorage::NRdma::TNullContext> context,
        size_t requestBytes,
        size_t responseBytes) override
    {
        if (Unavailable || Stopped) {
            return MakeError(E_RDMA_UNAVAILABLE, "not connected");
        }

        if (responseBytes > MaxResponseBufferSize) {
            return MakeError(E_FAIL, "response exceeds maximum supported size");
        }

        return NCloud::NStorage::NRdma::TClientRequestPtr(
            std::make_unique<TTestRdmaClientRequest>(
                std::move(handler),
                std::move(context),
                requestBytes,
                responseBytes));
    }

    ui64 SendRequest(
        NCloud::NStorage::NRdma::TClientRequestPtr req,
        TCallContextBasePtr callContext) override
    {
        using namespace NCloud::NStorage::NRdma;

        Y_UNUSED(callContext);

        auto [parsed, error] =
            TTabletRdmaProtocol::Serializer()->Parse(req->RequestBuffer);
        UNIT_ASSERT_C(!HasError(error), FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(TTabletRdmaProtocol::TabletRequest),
            parsed.MsgId);

        const auto& requestEnvelope =
            static_cast<const NProtoPrivate::TTabletRdmaRequest&>(
                *parsed.Proto);
        const ui32 methodId = requestEnvelope.GetMethodId();
        const size_t bodySize =
            parsed.Data.size() - requestEnvelope.GetPayloadSize();
        ++MethodIdToRequestCount[methodId];
        MethodIdToRequestBody[methodId] = TString(parsed.Data.Head(bodySize));
        MethodIdToRequestPayload[methodId] =
            TString(parsed.Data.Tail(bodySize));
        MethodIdToResponseBufferSize[methodId] = req->ResponseBuffer.size();

        auto handler = req->Handler;

        const bool responseTooLarge =
            req->ResponseBuffer.size() < MinResponseBufferSize;

        if (Failing || Throttling || responseTooLarge) {
            const auto responseBytes = SerializeError(
                responseTooLarge ? E_RDMA_RESPONSE_TOO_LARGE : E_TIMEOUT,
                "request failed",
                req->ResponseBuffer);
            handler->HandleResponse(
                std::move(req),
                Throttling ? RDMA_PROTO_THROTTLED : RDMA_PROTO_FAIL,
                responseBytes);
            return 0;
        }

        const auto* response = MethodIdToResponse.FindPtr(methodId);
        UNIT_ASSERT_C(response, "no response for the request " << methodId);

        NProtoPrivate::TTabletRdmaResponse envelope;
        envelope.SetMethodId(response->MethodId);
        envelope.SetPayloadSize(response->Payload.size());

        const TString data = response->Record + response->Payload;

        const size_t dataOffset =
            TProtoMessageSerializer::SerializeWithDataLength(
                req->ResponseBuffer,
                TTabletRdmaProtocol::TabletResponse,
                0 /* flags */,
                envelope,
                data.size());
        memcpy(
            const_cast<char*>(req->ResponseBuffer.data()) + dataOffset,
            data.data(),
            data.size());

        handler->HandleResponse(
            std::move(req),
            RDMA_PROTO_OK,
            dataOffset + data.size());
        return 0;
    }

    void CancelRequest(ui64 clientRequestId) override
    {
        Y_UNUSED(clientRequestId);
    }

    NThreading::TFuture<void> Stop() override
    {
        Stopped = true;
        return NThreading::MakeFuture();
    }

    void TryForceReconnect() override
    {}

    size_t GetMaxBufferSize() const override
    {
        return MaxResponseBufferSize;
    }
};

}   // namespace NCloud::NFileStore::NStorage
