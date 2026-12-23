#include "host_endpoint.h"

#include "peer_request_sender.h"

namespace NCloud::NBlockStore::NIcV2 {

using NCloud::NIcV2::IPeerManagerPtr;
using NCloud::NIcV2::IPeerPtr;
using NCloud::NIcV2::TPeerStatus;

////////////////////////////////////////////////////////////////////////////////

THostDataEndpoint::THostDataEndpoint(IPeerPtr peer, IDataEndpointPtr endpoint)
    : Peer(std::move(peer))
    , Endpoint(std::move(endpoint))
{}

IDataEndpointPtr THostDataEndpoint::GetEndpoint() const
{
    return Endpoint;
}

IPeerPtr THostDataEndpoint::GetPeer() const
{
    return Peer;
}

TPeerStatus THostDataEndpoint::GetStatus() const
{
    Y_DEBUG_ABORT_UNLESS(Peer);

    return Peer->GetStatus();
}

////////////////////////////////////////////////////////////////////////////////

TResultOrError<THostDataEndpoint> CreateHostDataEndpoint(
    TString host,
    ui16 port,
    IClientConnectionHandlerPtr handler,
    IPeerManagerPtr peers,
    TDataConfig dataConfig,
    NCloud::NIcV2::IPeerMetricsPtr peerMetrics,
    TDataPlaneCounters counters)
{
    if (!peers || !dataConfig.IsValid()) {
        return MakeError(
            E_ARGUMENT,
            "invalid IC V2 host endpoint configuration");
    }

    auto [peer, error] =
        peers->CreatePeer(
            std::move(host),
            port,
            std::move(handler),
            std::move(peerMetrics));
    if (HasError(error)) {
        return error;
    }
    auto sender = CreateDataRequestSender(peer);
    auto endpoint =
        CreateDataEndpoint(std::move(sender), dataConfig, std::move(counters));
    return THostDataEndpoint(std::move(peer), std::move(endpoint));
}

}   // namespace NCloud::NBlockStore::NIcV2
