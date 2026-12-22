#include "metrics.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NCloud::NBlockStore::NIcV2 {

namespace {

using NCloud::NIcV2::EPeerFailureReason;
using NCloud::NIcV2::EPeerState;
using NCloud::NIcV2::IPeerMetrics;
using NCloud::NIcV2::ITransportMetrics;
using NCloud::NIcV2::ITransportMetricsPtr;

////////////////////////////////////////////////////////////////////////////////

const TCellPeerCounters::TCounterPtr& FailureCounter(
    const TCellPeerCounters& counters,
    EPeerFailureReason reason)
{
    switch (reason) {
        case EPeerFailureReason::DnsTimeout:
        case EPeerFailureReason::ConnectTimeout:
        case EPeerFailureReason::HandshakeTimeout:
            return counters.ConnectionTimeouts;
        // The transport may drop the link during the setup; such a close is
        // reported as a connection failure.
        case EPeerFailureReason::DnsError:
        case EPeerFailureReason::ConnectError:
        case EPeerFailureReason::TransportError:
        case EPeerFailureReason::PeerClosed:
            return counters.ConnectErrors;
        case EPeerFailureReason::HandshakeError:
        case EPeerFailureReason::ChannelSetupError:
        case EPeerFailureReason::InternalError:
        case EPeerFailureReason::ProtocolError:
        case EPeerFailureReason::HandlerFailed:
        case EPeerFailureReason::Local:
            return counters.ConnectionSetupErrors;
    }
    Y_UNREACHABLE();
}

const TCellPeerCounters::TCounterPtr& CloseCounter(
    const TCellPeerCounters& counters,
    EPeerFailureReason reason)
{
    switch (reason) {
        case EPeerFailureReason::Local:
            return counters.ChannelLocalCloses;
        case EPeerFailureReason::TransportError:
        case EPeerFailureReason::PeerClosed:
            return counters.ChannelTransportCloses;
        default:
            // ProtocolError and HandlerFailed; a connect-phase reason here
            // would be a protocol error too.
            return counters.ChannelProtocolCloses;
    }
}

TCellPeerCounters::TCounterPtr StateCounter(
    const TCellPeerCounters& counters,
    EPeerState state)
{
    switch (state) {
        case EPeerState::Idle:
            return nullptr;
        case EPeerState::Connecting:
            return counters.PeersConnecting;
        case EPeerState::Connected:
            return counters.PeersConnected;
        case EPeerState::Disconnected:
            return counters.PeersDisconnected;
    }
    Y_UNREACHABLE();
}

////////////////////////////////////////////////////////////////////////////////

class TTransportMetrics final: public ITransportMetrics
{
    const NMonitoring::TDynamicCounters::TCounterPtr OutputQueueBytes;
    const NMonitoring::TDynamicCounters::TCounterPtr OutputQueueLimitReached;

public:
    explicit TTransportMetrics(const NMonitoring::TDynamicCountersPtr& counters)
        : OutputQueueBytes(counters->GetCounter("OutputQueueBytes", false))
        , OutputQueueLimitReached(
              counters->GetCounter("OutputQueueLimitReached", true))
    {}

    // ITransportMetrics implementation
    void OnOutputQueueBytesChanged(i64 delta) override
    {
        OutputQueueBytes->Add(delta);
    }

    void OnOutputQueueLimitReached() override
    {
        ++*OutputQueueLimitReached;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPeerMetrics final: public IPeerMetrics
{
    const TCellPeerCounters Counters;
    // The gauge of the current state; null while Idle.
    TCellPeerCounters::TCounterPtr Held;

public:
    explicit TPeerMetrics(TCellPeerCounters counters)
        : Counters(std::move(counters))
    {}

    ~TPeerMetrics() override
    {
        if (Held) {
            --*Held;
        }
    }

    // IPeerMetrics implementation
    void OnConnectionFailed(EPeerFailureReason reason) override
    {
        ++*Counters.ConnectionFailures;
        ++*FailureCounter(Counters, reason);
    }

    void OnStateChanged(EPeerState state) override
    {
        auto counter = StateCounter(Counters, state);
        if (counter == Held) {
            return;
        }
        if (state == EPeerState::Connecting) {
            ++*Counters.ConnectionAttempts;
        } else if (state == EPeerState::Connected) {
            ++*Counters.ConnectionEstablished;
        }
        if (Held) {
            --*Held;
        }
        Held = std::move(counter);
        if (Held) {
            ++*Held;
        }
    }

    void OnChannelClosed(EPeerFailureReason reason) override
    {
        ++*Counters.ChannelCloses;
        ++*CloseCounter(Counters, reason);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ITransportMetricsPtr CreateTransportMetrics(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    Y_DEBUG_ABORT_UNLESS(counters);

    return std::make_shared<TTransportMetrics>(counters);
}

TServiceCounters MakeServiceCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    Y_DEBUG_ABORT_UNLESS(counters);

    TServiceCounters result;
    result.AcceptedConnections =
        counters->GetCounter("AcceptedConnections", true);
    result.RejectedConnections =
        counters->GetCounter("RejectedConnections", true);
    result.ListenerErrors = counters->GetCounter("ListenerErrors", true);
    result.Listening = counters->GetCounter("Listening", false);
    result.HandshakeErrors = counters->GetCounter("HandshakeErrors", true);
    result.HandshakeTimeouts = counters->GetCounter("HandshakeTimeouts", true);
    result.PendingHandshakes = counters->GetCounter("PendingHandshakes", false);
    result.ChannelActivationErrors =
        counters->GetCounter("ChannelActivationErrors", true);
    result.ActiveConnections = counters->GetCounter("ActiveConnections", false);
    result.DataBindingLimitReached =
        counters->GetCounter("DataBindingLimitReached", true);
    return result;
}

TCellPeerCounters MakeCellPeerCounters(
    const NMonitoring::TDynamicCountersPtr& cellCounters)
{
    Y_DEBUG_ABORT_UNLESS(cellCounters);

    TCellPeerCounters result;
    result.ConnectionAttempts =
        cellCounters->GetCounter("ConnectionAttempts", true);
    result.ConnectionEstablished =
        cellCounters->GetCounter("ConnectionEstablished", true);
    result.ConnectionFailures =
        cellCounters->GetCounter("ConnectionFailures", true);
    result.ChannelCloses =
        cellCounters->GetCounter("ChannelCloses", true);
    result.PeersConnecting =
        cellCounters->GetCounter("PeersConnecting", false);
    result.PeersConnected =
        cellCounters->GetCounter("PeersConnected", false);
    result.PeersDisconnected =
        cellCounters->GetCounter("PeersDisconnected", false);
    result.OutgoingDataEndpoints =
        cellCounters->GetCounter("OutgoingDataEndpoints", false);
    result.ConnectionTimeouts =
        cellCounters->GetCounter("ConnectionTimeouts", true);
    result.ConnectErrors =
        cellCounters->GetCounter("ConnectErrors", true);
    result.ConnectionSetupErrors =
        cellCounters->GetCounter("ConnectionSetupErrors", true);
    result.ChannelTransportCloses =
        cellCounters->GetCounter("ChannelTransportCloses", true);
    result.ChannelProtocolCloses =
        cellCounters->GetCounter("ChannelProtocolCloses", true);
    result.ChannelLocalCloses =
        cellCounters->GetCounter("ChannelLocalCloses", true);
    return result;
}

NCloud::NIcV2::IPeerMetricsPtr CreatePeerMetrics(TCellPeerCounters counters)
{
    return std::make_shared<TPeerMetrics>(std::move(counters));
}

}   // namespace NCloud::NBlockStore::NIcV2
