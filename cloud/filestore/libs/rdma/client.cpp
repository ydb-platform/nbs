#include "client.h"

#include "protocol.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

#include <contrib/ydb/library/actors/util/rope.h>

#include <util/generic/ylimits.h>
#include <util/string/builder.h>

namespace NCloud::NFileStore::NStorage {

namespace {

using namespace NCloud::NStorage::NRdma;

////////////////////////////////////////////////////////////////////////////////

size_t MaxEnvelopeSize()
{
    static const size_t maxEnvelopeSize = [] {
        NProtoPrivate::TTabletRdmaResponse envelope;
        envelope.SetMethodId(Max<ui32>());
        envelope.SetPayloadSize(Max<ui32>());
        return TProtoMessageSerializer::MessageByteSize(envelope, 0);
    }();

    return maxEnvelopeSize;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TClientRequestPtr> AllocateRdmaTabletRequest(
    IClientEndpoint& endpoint,
    IClientRequestHandlerPtr handler,
    ui32 methodId,
    const google::protobuf::Message& request,
    const TRope& payload,
    size_t maxResponseBytes)
{
    const size_t requestBytes = request.ByteSizeLong();
    const size_t payloadBytes = payload.GetSize();

    NProtoPrivate::TTabletRdmaRequest envelope;
    envelope.SetMethodId(methodId);
    envelope.SetPayloadSize(payloadBytes);

    auto [clientRequest, allocationError] = endpoint.AllocateRequest(
        std::move(handler),
        nullptr /* context */,
        TProtoMessageSerializer::MessageByteSize(
            envelope,
            requestBytes + payloadBytes),
        MaxEnvelopeSize() + maxResponseBytes);

    if (HasError(allocationError)) {
        return std::move(allocationError);
    }

    auto error = SafeExecute<NProto::TError>(
        [&]
        {
            const size_t offset =
                TProtoMessageSerializer::SerializeWithDataLength(
                    clientRequest->RequestBuffer,
                    TTabletRdmaProtocol::TabletRequest,
                    0 /* flags */,
                    envelope,
                    requestBytes + payloadBytes);

            auto* body =
                const_cast<char*>(clientRequest->RequestBuffer.data()) + offset;
            auto* end = request.SerializeWithCachedSizesToArray(
                reinterpret_cast<ui8*>(body));
            Y_DEBUG_ABORT_UNLESS(
                end == reinterpret_cast<ui8*>(body) + requestBytes);

            TRopeUtils::Memcpy(
                body + requestBytes,
                payload.Begin(),
                payloadBytes);

            return NProto::TError();
        });

    if (HasError(error)) {
        return error;
    }

    return std::move(clientRequest);
}

size_t GetMaxRdmaTabletResponseBytes(const IClientEndpoint& endpoint)
{
    const size_t maxBufferSize = endpoint.GetMaxBufferSize();
    return maxBufferSize > MaxEnvelopeSize()
        ? maxBufferSize - MaxEnvelopeSize()
        : 0;
}

TResultOrError<ui32> ParseRdmaTabletResponse(
    const TClientRequest& request,
    ui32 status,
    size_t responseBytes,
    google::protobuf::Message* response,
    TStringBuf* payload)
{
    const TStringBuf buffer = request.ResponseBuffer.Head(responseBytes);

    if (status == RDMA_PROTO_THROTTLED) {
        return MakeError(E_FS_THROTTLED, ParseError(buffer).GetMessage());
    }

    if (status != RDMA_PROTO_OK) {
        return ParseError(buffer);
    }

    auto resultOrError = TTabletRdmaProtocol::Serializer()->Parse(buffer);
    if (HasError(resultOrError)) {
        return resultOrError.GetError();
    }

    auto parsed = resultOrError.ExtractResult();
    if (parsed.MsgId != TTabletRdmaProtocol::TabletResponse) {
        return MakeError(
            E_NOT_IMPLEMENTED,
            "unexpected RDMA message id in response");
    }

    const auto* envelope =
        static_cast<const NProtoPrivate::TTabletRdmaResponse*>(
            parsed.Proto.get());

    const size_t payloadSize = envelope->GetPayloadSize();
    if (payloadSize > parsed.Data.size()) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "invalid payload size in RDMA response for"
                             << " method " << envelope->GetMethodId());
    }

    const TStringBuf body = parsed.Data.Head(parsed.Data.size() - payloadSize);

    if (!response->ParseFromArray(body.data(), body.size())) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "malformed RDMA response body for method "
                             << envelope->GetMethodId());
    }

    *payload = parsed.Data.Tail(body.size());

    return envelope->GetMethodId();
}

}   // namespace NCloud::NFileStore::NStorage
