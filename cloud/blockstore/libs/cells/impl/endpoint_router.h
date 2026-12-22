#pragma once

#include <cloud/blockstore/libs/cells/iface/connection.h>
#include <cloud/blockstore/libs/service/service.h>

#include <memory>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

// The part of a router that decides what it points at. Kept separate so that
// something else can stand between a chooser and the router it drives.
struct ITransportTarget
{
    virtual ~ITransportTarget() = default;

    // Returns false when the target no longer accepts updates from its owner.
    virtual bool SetTarget(IBlockStorePtr target) = 0;
};

using ITransportTargetPtr = std::shared_ptr<ITransportTarget>;

////////////////////////////////////////////////////////////////////////////////

// Forwards every request to the endpoint currently selected for it. Knows
// nothing about what makes one endpoint preferable to another: the target is
// chosen from the outside and may be replaced at any moment, from any thread.
//
// A request keeps the target it started on alive until it completes, so
// replacing the target never disturbs the requests already in flight.
//
// Start() and Stop() do not reach the target: the router forwards requests,
// not lifetime. Forwarding them would be wrong rather than merely useless - a
// target can be an endpoint shared with others.
//
// AllocateBuffer goes to whichever target is current, with nothing tying the
// buffer to the target that will serve the request it is used for - callers
// needing registered memory must not allocate through the router.
struct IEndpointRouter
    : public IBlockStore
    , public ITransportTarget
{
    struct TTargetSnapshot
    {
        IBlockStorePtr Endpoint;
        TEndpointIoStats Io;
    };

    // The endpoint and counters come from the same target. SetTarget resets
    // the counters even when it installs an endpoint previously used here.
    virtual TTargetSnapshot GetTargetSnapshot() const = 0;
};

using IEndpointRouterPtr = std::shared_ptr<IEndpointRouter>;

IEndpointRouterPtr CreateEndpointRouter(IBlockStorePtr target);

}   // namespace NCloud::NBlockStore::NCells
