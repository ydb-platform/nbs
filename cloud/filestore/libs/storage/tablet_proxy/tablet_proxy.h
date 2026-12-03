#pragma once

#include "public.h"

#include <cloud/filestore/libs/service/public.h>
#include <cloud/filestore/libs/storage/core/public.h>

#include <cloud/storage/core/libs/diagnostics/public.h>
#include <cloud/storage/core/libs/kikimr/public.h>
#include <cloud/storage/core/libs/rdma/iface/public.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

NActors::IActorPtr CreateIndexTabletProxy(
    TStorageConfigPtr config,
    ITraceSerializerPtr traceSerializer,
    IFileSystemEventHandlerPtr fileSystemEventHandler,
    NCloud::NStorage::NRdma::IClientPtr rdmaClient);

}   // namespace NCloud::NFileStore::NStorage
