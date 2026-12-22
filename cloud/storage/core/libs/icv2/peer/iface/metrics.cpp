#include "metrics.h"

#include <memory>

namespace NCloud::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TPeerMetricsStub final: public IPeerMetrics
{
public:
    void OnConnectionFailed(EPeerFailureReason reason) override
    {
        Y_UNUSED(reason);
    }

    void OnStateChanged(EPeerState state) override
    {
        Y_UNUSED(state);
    }

    void OnChannelClosed(EPeerFailureReason reason) override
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
