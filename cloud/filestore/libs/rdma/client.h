#pragma once

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <google/protobuf/message.h>

#include <util/generic/strbuf.h>

class TRope;

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Allocates a request of the RDMA client endpoint and encodes a tablet request
// into it. maxResponseBytes is the largest response record that the request can
// get; a larger one fails the request.
TResultOrError<NCloud::NStorage::NRdma::TClientRequestPtr>
AllocateRdmaTabletRequest(
    NCloud::NStorage::NRdma::IClientEndpoint& endpoint,
    NCloud::NStorage::NRdma::IClientRequestHandlerPtr handler,
    ui32 methodId,
    const google::protobuf::Message& request,
    const TRope& payload,
    size_t maxResponseBytes);

// The largest maxResponseBytes that AllocateRdmaTabletRequest takes for the
// endpoint.
size_t GetMaxRdmaTabletResponseBytes(
    const NCloud::NStorage::NRdma::IClientEndpoint& endpoint);

// Decodes the response to such a request, as its handler gets it, into
// response and returns the event type of the response.
//
// Returns an error if the tablet has not answered the request: E_FS_THROTTLED
// if the RDMA server throttled it, any other error is a failure of the
// transport. The tablet's own errors come inside the response record.
TResultOrError<ui32> ParseRdmaTabletResponse(
    const NCloud::NStorage::NRdma::TClientRequest& request,
    ui32 status,
    size_t responseBytes,
    google::protobuf::Message* response);

// The same, but leaves the response record serialized: record references the
// response buffer of the request.
TResultOrError<ui32> ParseRdmaTabletResponse(
    const NCloud::NStorage::NRdma::TClientRequest& request,
    ui32 status,
    size_t responseBytes,
    TStringBuf* record);

}   // namespace NCloud::NFileStore::NStorage
