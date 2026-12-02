#pragma once

#include "public.h"

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <library/cpp/logger/log.h>

#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Starts the endpoint of the RDMA server that serves tablet requests. A
// connection is bound to the pipe server that the client passes when it
// connects: endpointHandler returns the handler of the connection, a connect
// without a pipe server is rejected. For every request the endpoint decodes
// the envelope, passes the request to the handler of the connection and
// encodes its response. Returns an error if the endpoint cannot be started.
NProto::TError StartRdmaTabletEndpoint(
    NCloud::NStorage::NRdma::IServer& server,
    const TString& host,
    ui32 port,
    TLog log,
    IRdmaTabletEndpointHandlerPtr endpointHandler);

}   // namespace NCloud::NFileStore::NStorage
