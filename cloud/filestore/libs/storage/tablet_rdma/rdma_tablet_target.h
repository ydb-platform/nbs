#pragma once

#include "rdma_tablet_registry.h"

#include <cloud/filestore/config/rdma.pb.h>

#include <cloud/storage/core/libs/actors/public.h>
#include <cloud/storage/core/libs/common/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

#include <util/datetime/base.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

/**
 * Returns the endpoint that the clients connect to in order to reach the
 * target created from the same config: the listen port, and the listen
 * address unless it is a wildcard one - then the host name of the node. If
 * the source interface of the RDMA server is set, the server listens on the
 * address of that interface, so that address is returned instead.
 */
NProto::TRdmaEndpoint GetRdmaTabletEndpoint(const NProto::TRdmaConfig& config);

/**
 * Returns the time given to a tablet to answer a request received over RDMA
 * (1 minute by default, zero means no timeout).
 */
TDuration GetRdmaTabletRequestTimeout(const NProto::TRdmaConfig& config);

/**
 * Creates the component that serves the index tablets of the node over RDMA.
 *
 * Start() starts the RDMA server and opens the endpoint for the tablet
 * requests. If the endpoint cannot be opened, it
 * reports a critical event and stops the RDMA server; the node keeps serving
 * over the pipe. Stop() stops the RDMA server.
 *
 * @param config - RDMA config file; the listen address and the listen port
 *  are taken from it.
 * @param logging - Log of the request handling.
 * @param actorSystem - Actor system of the node.
 * @param server - RDMA server to listen with (see CreateRdmaServer); the
 *  component starts and stops it.
 * @param registry - Pipe servers of the node's tablets; the same registry is
 *  passed to the tablets.
 */
IStartablePtr CreateRdmaTabletTarget(
    const NProto::TRdmaConfig& config,
    ILoggingServicePtr logging,
    IActorSystemPtr actorSystem,
    NCloud::NStorage::NRdma::IServerPtr server,
    TRdmaTabletRegistryPtr registry);

}   // namespace NCloud::NFileStore::NStorage
