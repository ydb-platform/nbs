#include "client.h"

#include "protocol.h"

#include <cloud/filestore/private/api/protos/tablet.pb.h>

#include <cloud/storage/core/libs/rdma/iface/client.h>
#include <cloud/storage/core/libs/rdma/iface/protobuf.h>
#include <cloud/storage/core/libs/rdma/iface/protocol.h>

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
        return TProtoMessageSerializer::MessageByteSize(envelope, 0);
    }();

    return maxEnvelopeSize;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TResultOrError<TClientRequestPtr> AllocateRdmaTabletRequest(
    IClientEndpoint& endpoint,
    IClientRequestHandlerPtr handler,
    const NProtoPrivate::TTabletRdmaRequest& envelope,
    const google::protobuf::Message& request,
    size_t maxResponseBytes)
{
    auto [clientRequest, allocationError] = endpoint.AllocateRequest(
        std::move(handler),
        nullptr,   // context
        TProtoMessageSerializer::MessageByteSize(
            envelope,
            request.ByteSizeLong()),
        MaxEnvelopeSize() + maxResponseBytes);

    if (HasError(allocationError)) {
        return std::move(allocationError);
    }

    auto error = SafeExecute<NProto::TError>(
        [&]
        {
            TProtoMessageSerializer::SerializeWithProtoData(
                clientRequest->RequestBuffer,
                TTabletRdmaProtocol::TabletRequest,
                0,   // flags
                envelope,
                request);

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
    google::protobuf::Message* response)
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

    if (!response->ParseFromArray(parsed.Data.data(), parsed.Data.size())) {
        return MakeError(
            E_ARGUMENT,
            TStringBuilder() << "malformed RDMA response body for method "
                             << envelope->GetMethodId());
    }

    return envelope->GetMethodId();
}

}   // namespace NCloud::NFileStore::NStorage
