#pragma once

#include <cloud/blockstore/libs/service/public.h>

#include <cloud/storage/core/libs/diagnostics/public.h>

namespace NCloud::NBlockStore::NCells {

////////////////////////////////////////////////////////////////////////////////

// Set by bootstrap, never by request headers. A shared control endpoint
// uses the server-stamped source. A cell data endpoint is internal to NBS.
enum class ECellIngress
{
    SharedControl,
    CellData,
};

// Regular I/O always uses the mounted path. The trusted route is selected
// only for whitelisted cell control operations and sessionless copy writes.
IBlockStorePtr CreateCellForwardService(
    IBlockStorePtr authorized,
    IBlockStorePtr trusted,
    ILoggingServicePtr logging,
    ECellIngress ingress);

}   // namespace NCloud::NBlockStore::NCells
