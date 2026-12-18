#pragma once

#include "test_env.h"

#include <util/generic/string.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Every block has its own pattern, [64_KB, 80_KB) does not compress.
TString MakeCompressibleData(size_t size);

// The first chunk of the blobs which Compaction writes does not decompress.
NActors::TTestActorRuntime::TEventObserverHolder SpoilCompactionBlobContent(
    TTestEnv& env);

// The compression info of the blobs which Compaction adds does not match the
// blob size.
NActors::TTestActorRuntime::TEventObserverHolder SpoilCompactionBlobCompressionInfo(
    TTestEnv& env);

}   // namespace NCloud::NFileStore::NStorage
