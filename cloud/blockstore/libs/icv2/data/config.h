#pragma once

#include <util/generic/size_literals.h>

namespace NCloud::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

struct TDataConfig
{
    // Endpoints account for expected read responses and queue at either limit.
    // The target rejects requests that exceed its limits.
    ui32 MaxInflightRequests = 1024;
    // Both sides count write payloads. The target also reserves read buffers.
    ui64 MaxInflightBytes = 64_MB;
    // The target processes incoming requests on the receiving thread.
    bool SyncExecute = false;

    bool IsValid() const;
};

}   // namespace NCloud::NBlockStore::NIcV2
