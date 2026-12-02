#pragma once

#include "rdma_tablet_registry.h"

#include <cloud/filestore/libs/rdma/public.h>

#include <cloud/storage/core/libs/actors/public.h>

#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// True for the methods the handler forwards to the tablet: the service
// requests and the data-path tablet requests (FILESTORE_RDMA_REQUESTS).
bool IsRdmaTabletMethod(ui32 methodId);

/**
 * Creates the handler of the RDMA target's endpoint. When a client connects,
 * it finds the client's pipe server in the registry and returns the handler of
 * the connection; a connect for an unknown pipe server is rejected. That
 * handler is called on the poller threads: it parses the typed request and
 * sends it to the tablet of the pipe server, as if it came through that pipe,
 * until the pipe server leaves the registry.
 *
 * @param actorSystem - Actor system of the node, used to send the request to
 *  the tablet and the tracking event to the tablet's forwarder, and for
 *  logging.
 * @param registry - Pipe servers of the node's tablets, each with the
 *  forwarder of its tablet
 */
IRdmaTabletEndpointHandlerPtr CreateActorSystemRdmaEndpointHandler(
    IActorSystemPtr actorSystem,
    TRdmaTabletRegistryPtr registry);

}   // namespace NCloud::NFileStore::NStorage
