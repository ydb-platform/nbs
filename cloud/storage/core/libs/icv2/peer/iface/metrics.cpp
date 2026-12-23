#include "metrics.h"

#include <memory>

namespace NCloud::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TPeerMetricsStub final: public IPeerMetrics
{
public:
    void OnConnectionFailed(EPeerFailureReason reason) noexcept override
    {
        Y_UNUSED(reason);
    }

    void OnStateChanged(EPeerState state) noexcept override
    {
        Y_UNUSED(state);
    }

    void OnChannelClosed(EChannelCloseReason reason) noexcept override
    {
        Y_UNUSED(reason);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IPeerMetricsPtr CreatePeerMetricsStub()
{
    return std::make_shared<TPeerMetricsStub>();
}

}   // namespace NCloud::NIcV2
