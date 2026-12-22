#pragma once

#include "status.h"

#include <util/generic/ptr.h>

namespace NCloud::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Why an outgoing connection attempt or an established channel ended.
enum class EPeerFailureReason
{
    DnsError,
    DnsTimeout,
    ConnectError,
    ConnectTimeout,
    HandshakeError,
    HandshakeTimeout,
    ChannelSetupError,   // Channel creation or activation failed.
    InternalError,       // A connection step threw an exception.
    TransportError,
    PeerClosed,
    ProtocolError,
    HandlerFailed,
    Local,
};

// Informational callbacks. They must not throw, block or retain the peer.
struct IPeerMetrics
{
    virtual ~IPeerMetrics() = default;

    virtual void OnConnectionFailed(EPeerFailureReason reason) = 0;

    // Repeated notifications of the same state are possible. Connecting means
    // a new attempt, Connected a successful one.
    virtual void OnStateChanged(EPeerState state) = 0;

    virtual void OnChannelClosed(EPeerFailureReason reason) = 0;
};

using IPeerMetricsPtr = std::shared_ptr<IPeerMetrics>;

// Returns metrics that ignore all notifications.
IPeerMetricsPtr CreatePeerMetricsStub();

}   // namespace NCloud::NIcV2
