#pragma once

#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/icv2/peer/iface/metrics.h>
#include <cloud/storage/core/libs/icv2/transport/transport.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Service-level counters. Listening, PendingHandshakes and ActiveConnections
// are gauges, the rest are rates.
struct TServiceCounters
{
    using TCounterPtr = NMonitoring::TDynamicCounters::TCounterPtr;

    TCounterPtr AcceptedConnections;
    TCounterPtr RejectedConnections;
    TCounterPtr ListenerErrors;
    TCounterPtr Listening;
    TCounterPtr HandshakeErrors;
    TCounterPtr HandshakeTimeouts;
    TCounterPtr PendingHandshakes;
    TCounterPtr ChannelActivationErrors;
    TCounterPtr ActiveConnections;
    TCounterPtr DataBindingLimitReached;
};

TServiceCounters MakeServiceCounters(
    const NMonitoring::TDynamicCountersPtr& counters);

// Reports the shared output queue: the OutputQueueBytes gauge and
// OutputQueueLimitReached.
NCloud::NIcV2::ITransportMetricsPtr CreateTransportMetrics(
    const NMonitoring::TDynamicCountersPtr& counters);

// Counters of one remote cell, shared by all peers bound to it.
struct TCellPeerCounters
{
    using TCounterPtr = NMonitoring::TDynamicCounters::TCounterPtr;

    TCounterPtr ConnectionAttempts;
    TCounterPtr ConnectionEstablished;
    TCounterPtr ConnectionFailures;
    TCounterPtr ChannelCloses;
    // Idle is never reported.
    TCounterPtr PeersConnecting;
    TCounterPtr PeersConnected;
    TCounterPtr PeersDisconnected;
    TCounterPtr OutgoingDataEndpoints;

    // Add up to ConnectionFailures.
    // Any stage timed out.
    TCounterPtr ConnectionTimeouts;
    // Unreachable peer or link dropped during the setup.
    TCounterPtr ConnectErrors;
    // Handshake or channel setup failed.
    TCounterPtr ConnectionSetupErrors;

    // Add up to ChannelCloses.
    // By the transport or by the peer.
    TCounterPtr ChannelTransportCloses;
    // Protocol error or handler failure.
    TCounterPtr ChannelProtocolCloses;
    TCounterPtr ChannelLocalCloses;
};

TCellPeerCounters MakeCellPeerCounters(
    const NMonitoring::TDynamicCountersPtr& cellCounters);

// Reports one peer. State notifications are serialized by the peer; the
// state gauge is released with the metrics.
NCloud::NIcV2::IPeerMetricsPtr CreatePeerMetrics(TCellPeerCounters counters);

}   // namespace NCloud::NBlockStore::NIcV2
