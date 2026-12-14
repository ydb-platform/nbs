#pragma once

#include "config.h"

#include <cloud/blockstore/libs/service/public.h>

#include <cloud/storage/core/libs/icv2/request_channel/request_channel.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Forwards incoming read/write/zero requests to the supplied IBlockStore.
// Reads larger than MaxSubRequestSize are rejected with E_REJECTED.
// Route channel request callbacks to HandleRequest before activating channels.
// Keep the service and executor running until Stop returns; the target does
// not start or stop them. Stop waits for accepted work.
// Queued requests fail if the target is gone when execution starts.
// Started storage operations keep their resources alive and finish normally.
struct IDataTarget: public NCloud::NIcV2::IRequestChannelHandler
{
    ~IDataTarget() override;

    // Rejects new work without waiting or cancelling storage operations.
    // Safe to call from callbacks.
    virtual void RequestStop() = 0;

    // First close the source channels and wait for their WhenClosed futures.
    // Call outside callbacks; waits for accepted work and replies to finish.
    virtual void Stop() = 0;
};

using IDataTargetPtr = std::shared_ptr<IDataTarget>;

// Pass a null executor to process requests inline. A non-null executor must
// enqueue tasks asynchronously. The storage future must complete after
// releasing any guards acquired from the request's scatter-gather list.
TResultOrError<IDataTargetPtr> CreateDataTarget(
    IBlockStorePtr service,
    ITaskQueuePtr executor,
    TDataConfig config);

}   // namespace NCloud::NBlockStore::NIcV2
