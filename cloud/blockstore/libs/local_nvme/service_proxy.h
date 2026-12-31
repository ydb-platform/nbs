#pragma once

#include "public.h"

#include <cloud/blockstore/libs/service/public.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

// CMS REMOVE_HOST and REMOVE_DEVICE actions for `hostName` get E_TRY_AGAIN
// while the affected local NVMe devices need cleanup.
IBlockStorePtr CreateLocalNVMeServiceProxy(
    IBlockStorePtr blockStoreService,
    ILocalNVMeServicePtr localNVMeService,
    TString hostName);

}   // namespace NCloud::NBlockStore
