#pragma once

#include "public.h"

#include <cloud/blockstore/libs/config/blockstore_config.h>
#include <cloud/blockstore/libs/storage/core/public.h>

#include <util/datetime/base.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Create a node-local manager with initial configuration rules and optional CLI
// overrides. Treat a null initialConfig as an empty configuration.
NActors::IActorPtr CreateVolumeThrottlingManager(
    TDuration cycleTime,
    TVolumeThrottlingConfigPtr initialConfig = {});

}   // namespace NCloud::NBlockStore::NStorage
