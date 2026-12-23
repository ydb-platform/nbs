#pragma once

#include "status.h"

#include <util/generic/ptr.h>

namespace NCloud::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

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
};

enum class EChannelCloseReason
{
    TransportError,
    ProtocolError,
    HandlerFailed,
    Local,
};

// Informational callbacks. They must not throw, block or retain the peer.
struct IPeerMetrics
{
    virtual ~IPeerMetrics() = default;

    virtual void OnConnectionFailed(EPeerFailureReason reason) noexcept = 0;

    // Called under the peer lock. Do not call back into the peer.
    // Count attempts and successes only on transitions into Connecting
    // and Connected respectively. Ignore repeated notifications.
    virtual void OnStateChanged(EPeerState state) noexcept = 0;

    virtual void OnChannelClosed(EChannelCloseReason reason) noexcept = 0;
};

using IPeerMetricsPtr = std::shared_ptr<IPeerMetrics>;

// Returns metrics that ignore all notifications.
IPeerMetricsPtr CreatePeerMetricsStub();

}   // namespace NCloud::NIcV2
