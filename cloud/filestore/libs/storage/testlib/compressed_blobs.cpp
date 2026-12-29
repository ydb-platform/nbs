#include "compressed_blobs.h"

#include <cloud/filestore/libs/storage/tablet/events/tablet_private.h>

#include <util/generic/size_literals.h>
#include <util/random/fast.h>

namespace NCloud::NFileStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

TString MakeCompressibleData(size_t size)
{
    TString data;
    data.ReserveAndResize(size);

    char* bytes = data.begin();
    for (size_t i = 0; i < size; ++i) {
        bytes[i] = static_cast<char>((i / 4_KB) * 3 + i % 7);
    }

    TReallyFastRng32 rng(42);
    for (size_t i = 64_KB; i < Min<size_t>(size, 80_KB); ++i) {
        bytes[i] = static_cast<char>(rng.Uniform(256));
    }

    return data;
}

TTestActorRuntime::TEventObserverHolder SpoilCompactionBlobContent(
    TTestEnv& env)
{
    using TRequest = TEvIndexTabletPrivate::TEvWriteBlobRequest;

    return env.GetRuntime().AddObserver<TRequest>(
        [] (TRequest::TPtr& ev) {
            auto* msg = ev->Get();
            using EMode = TEvIndexTabletPrivate::EWriteBlobMode;
            if (msg->Mode != EMode::Compaction) {
                return;
            }

            for (auto& blob: msg->Blobs) {
                // the header of the first chunk
                memset(blob.BlobContent.GetDataMut(), 0xFF, 8);
            }
        });
}

TTestActorRuntime::TEventObserverHolder SpoilCompactionBlobCompressionInfo(
    TTestEnv& env)
{
    using TRequest = TEvIndexTabletPrivate::TEvAddBlobRequest;

    return env.GetRuntime().AddObserver<TRequest>(
        [] (TRequest::TPtr& ev) {
            auto* msg = ev->Get();
            if (msg->Mode != EAddBlobMode::Compaction) {
                return;
            }

            for (auto& blob: msg->MixedBlobs) {
                if (blob.CompressionInfo) {
                    // the chunks do not add up to the blob size any more
                    blob.CompressionInfo->MutableCompressedChunkSizes()
                        ->RemoveLast();
                }
            }
        });
}

}   // namespace NCloud::NFileStore::NStorage
